//! All-seat policy with seat-local sequencing. No application resource inventory.
use crate::{
    authority::{Authorities, AuthorityError, Registration},
    master::Master,
};
use async_lock::Mutex as AsyncMutex;
use seat_context::{ContextId, ContextInfo, ErrorKind, validate_seat};
use seat_control::{Operation, Requester, Status, server::Client as Service};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::fd::{BorrowedFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use seat_control::VT_SEAT;
pub const EFFECT_LIMIT: Duration = Duration::from_secs(6);
#[derive(Debug)]
pub struct Error {
    pub kind: ErrorKind,
    pub text: String,
}
impl Error {
    fn new(kind: ErrorKind, text: impl ToString) -> Self {
        Self {
            kind,
            text: text.to_string(),
        }
    }
    fn invalid(text: impl ToString) -> Self {
        Self::new(ErrorKind::InvalidArgument, text)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind.name(), self.text)
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;
#[derive(Default)]
struct Policy {
    active: bool,
    effective: bool,
    closing: bool,
    cleanup_unconfirmed: bool,
    // Set before submitting graphics ioctls, including uncertain/partial
    // transitions. Only this context may settle its VT's modes.
    graphics_pending: bool,
    withdrawing: bool,
}
struct Context {
    id: ContextId,
    seat: String,
    vt: u32,
    lifetime: Registration,
    policy: Mutex<Policy>,
}
impl Context {
    fn live(&self) -> Result<()> {
        if self.policy.lock().unwrap().closing {
            return Err(Error::new(ErrorKind::NotAuthorized, "context is closing"));
        }
        if !self
            .lifetime
            .is_alive()
            .map_err(|e| Error::new(ErrorKind::CriticalFailure, e))?
        {
            return Err(Error::new(
                ErrorKind::NotAuthorized,
                "context master/authority lifetime ended",
            ));
        }
        Ok(())
    }
}
fn needs_withdrawal(context: &Context) -> bool {
    let policy = context.policy.lock().unwrap();
    policy.effective || policy.graphics_pending
}
fn release_slot(state: &mut State, context: &Context) {
    let slot = (context.seat.clone(), context.vt);
    if state.active.get(&slot) == Some(&context.id) {
        state.active.remove(&slot);
    }
}
struct State {
    authorities: Authorities,
    contexts: BTreeMap<ContextId, Arc<Context>>,
    seats: BTreeMap<String, Arc<AsyncMutex<()>>>,
    active: BTreeMap<(String, u32), ContextId>,
    foreground: Option<u32>,
    revision: u64,
}
pub struct Manager {
    state: Mutex<State>,
    services: Mutex<BTreeMap<String, Arc<Service>>>,
    manifests: PathBuf,
    vts: BTreeSet<u32>,
    vt: Option<linux_vt::Control>,
}
impl Manager {
    pub fn new(
        manifests: PathBuf,
        vts: BTreeSet<u32>,
        vt: Option<linux_vt::Control>,
    ) -> Result<Self> {
        if vts.iter().any(|vt| !(1..=63).contains(vt)) || (vts.is_empty() != vt.is_none()) {
            return Err(Error::invalid("VT claims and native control must match"));
        }
        Ok(Self {
            state: Mutex::new(State {
                authorities: Authorities::new(seat_control::MAX_CONTEXTS)
                    .map_err(authority_error)?,
                contexts: BTreeMap::new(),
                seats: BTreeMap::new(),
                active: BTreeMap::new(),
                foreground: None,
                revision: 0,
            }),
            services: Mutex::new(BTreeMap::new()),
            manifests,
            vts,
            vt,
        })
    }
    pub fn all_context_ids(&self) -> Vec<ContextId> {
        self.state
            .lock()
            .unwrap()
            .contexts
            .keys()
            .copied()
            .collect()
    }
    pub fn fence(&self) {
        let mut state = self.state.lock().unwrap();
        state.authorities.invalidate_all();
        Self::changed(&mut state);
    }
    pub fn revision(&self) -> u64 {
        self.state.lock().unwrap().revision
    }
    fn changed(state: &mut State) {
        state.revision = state.revision.checked_add(1).expect("revision exhaustion");
    }
    fn context(&self, id: ContextId) -> Result<Arc<Context>> {
        self.state
            .lock()
            .unwrap()
            .contexts
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "context not found"))
    }
    fn resolve(&self, authority: BorrowedFd<'_>) -> Result<Arc<Context>> {
        let id = self
            .state
            .lock()
            .unwrap()
            .authorities
            .resolve(authority)
            .map_err(authority_error)?;
        let context = self.context(id)?;
        context.live()?;
        Ok(context)
    }
    fn sequence(&self, seat: &str) -> Arc<AsyncMutex<()>> {
        self.state
            .lock()
            .unwrap()
            .seats
            .entry(seat.into())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }
    pub fn create_context(
        &self,
        seat: &str,
        vt: u32,
        master: Arc<Master>,
    ) -> Result<(OwnedFd, ContextId)> {
        validate_seat(seat).map_err(Error::invalid)?;
        if (seat == VT_SEAT && !self.vts.contains(&vt)) || (seat != VT_SEAT && vt != 0) {
            return Err(Error::invalid(
                "VT does not belong to the compiled VT seat/claimed set",
            ));
        }
        if !master
            .is_alive()
            .map_err(|e| Error::new(ErrorKind::NotAuthorized, e))?
        {
            return Err(Error::new(
                ErrorKind::NotAuthorized,
                "authenticated creating process exited",
            ));
        }
        let mut state = self.state.lock().unwrap();
        if state.contexts.len() >= seat_control::MAX_CONTEXTS {
            return Err(Error::new(ErrorKind::LimitExceeded, "context limit"));
        }
        let issued = state.authorities.issue().map_err(authority_error)?;
        if let Err(error) = state.authorities.bind_master(issued.context, master) {
            state.authorities.invalidate(issued.context);
            return Err(authority_error(error));
        }
        let lifetime = state
            .authorities
            .registration(issued.context)
            .map_err(authority_error)?;
        state.contexts.insert(
            issued.context,
            Arc::new(Context {
                id: issued.context,
                seat: seat.into(),
                vt,
                lifetime,
                policy: Mutex::new(Policy::default()),
            }),
        );
        state
            .seats
            .entry(seat.into())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())));
        Self::changed(&mut state);
        Ok((issued.endpoint, issued.context))
    }
    fn service(&self, name: &str) -> Result<Arc<Service>> {
        let mut services = self.services.lock().unwrap();
        if let Some(service) = services.get(name) {
            return Ok(service.clone());
        }
        if services.len() >= 128 {
            return Err(Error::new(
                ErrorKind::LimitExceeded,
                "service association limit",
            ));
        }
        let service = Arc::new(Service::from_manifest(&self.manifests, name).map_err(|e| {
            Error::new(
                if e.kind() == std::io::ErrorKind::NotFound {
                    ErrorKind::NotFound
                } else {
                    ErrorKind::NotAuthorized
                },
                e,
            )
        })?);
        services.insert(name.into(), service.clone());
        Ok(service)
    }
    fn services(&self) -> Vec<Arc<Service>> {
        self.services.lock().unwrap().values().cloned().collect()
    }
    fn eligible(&self, context: &Context) -> bool {
        context.seat != VT_SEAT || self.state.lock().unwrap().foreground == Some(context.vt)
    }
    async fn set_graphics(&self, context: &Context, graphics: bool, at: Instant) -> Result<()> {
        let control = self.vt.as_ref().expect("VT context has native control");
        seat_control::server::deadline(at, control.set_graphics(context.vt, graphics, at))
            .await
            .map_err(control_error)
    }
    async fn settle_modes(&self, context: &Context, at: Instant) -> Result<()> {
        if context.policy.lock().unwrap().graphics_pending {
            self.set_graphics(context, false, at).await?;
            context.policy.lock().unwrap().graphics_pending = false;
        }
        Ok(())
    }
    async fn enable(&self, context: &Context, at: Instant) -> Result<()> {
        context.live()?;
        if context.seat != VT_SEAT {
            return self.enable_providers(context, at).await;
        }
        debug_assert!(!context.policy.lock().unwrap().graphics_pending);
        context.policy.lock().unwrap().graphics_pending = true;
        let (result, contacted_providers) = match self.set_graphics(context, true, at).await {
            Ok(()) => (self.enable_providers(context, at).await, true),
            Err(error) => (Err(error), false),
        };
        if let Err(error) = result {
            let rollback = if contacted_providers {
                self.disable(context, at).await
            } else {
                self.settle_modes(context, at).await
            };
            if let Err(rollback) = rollback {
                return Err(Error::new(
                    ErrorKind::CriticalFailure,
                    format!("{error}; VT activation rollback incomplete: {rollback}"),
                ));
            }
            return Err(error);
        }
        Ok(())
    }
    async fn enable_providers(&self, context: &Context, at: Instant) -> Result<()> {
        context.live()?;
        let id = context.id.to_string().parse().expect("canonical UUID");
        for service in self.services() {
            context.live()?;
            service
                .update_if_attached(Operation::EnableContext(id), at)
                .await
                .map_err(control_error)?;
        }
        context.live()?;
        context.policy.lock().unwrap().effective = true;
        Ok(())
    }
    async fn disable(&self, context: &Context, at: Instant) -> Result<()> {
        if context.seat == VT_SEAT {
            context.policy.lock().unwrap().withdrawing = true;
        }
        let id = context.id.to_string().parse().expect("canonical UUID");
        for service in self.services() {
            service
                .update_if_attached(Operation::DisableContext(id), at)
                .await
                .map_err(control_error)?;
        }
        context.policy.lock().unwrap().effective = false;
        self.settle_modes(context, at).await?;
        context.policy.lock().unwrap().withdrawing = false;
        Ok(())
    }
    pub async fn activate(&self, id: ContextId, at: Instant) -> Result<()> {
        let context = self.context(id)?;
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        context.live()?;
        let slot = (context.seat.clone(), context.vt);
        if self.state.lock().unwrap().active.contains_key(&slot) {
            return Err(Error::new(
                ErrorKind::Busy,
                "active slot is occupied, including same-ID activation",
            ));
        }
        if self.eligible(&context)
            && let Err(error) = self.enable(&context, at).await
        {
            // Do not let a successor bypass incomplete rollback of this VT.
            if context.policy.lock().unwrap().graphics_pending {
                let mut state = self.state.lock().unwrap();
                state.active.insert(slot, id);
                Self::changed(&mut state);
            }
            return Err(error);
        }
        context.policy.lock().unwrap().active = true;
        let mut state = self.state.lock().unwrap();
        state.active.insert(slot, id);
        Self::changed(&mut state);
        Ok(())
    }
    pub async fn deactivate(&self, id: ContextId, at: Instant) -> Result<()> {
        let context = self.context(id)?;
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        context.live()?;
        if needs_withdrawal(&context) {
            self.disable(&context, at).await?;
        }
        context.policy.lock().unwrap().active = false;
        let mut state = self.state.lock().unwrap();
        release_slot(&mut state, &context);
        Self::changed(&mut state);
        Ok(())
    }
    pub async fn remove(&self, id: ContextId, at: Instant) -> Result<()> {
        let context = self.context(id)?;
        // Fence new operations and all delegated capabilities before waiting for
        // seat-local sequencing. Retain the original record through cleanup.
        {
            let mut state = self.state.lock().unwrap();
            state.authorities.invalidate(id);
            context.policy.lock().unwrap().closing = true;
            Self::changed(&mut state);
        }
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        if !self.state.lock().unwrap().contexts.contains_key(&id) {
            // A concurrent checked close already finished cleanup.
            return Ok(());
        }
        let wire_id = id.to_string().parse().expect("canonical UUID");
        let mut failure = None;
        let mut terminal = true;
        for service in self.services() {
            if let Err(error) = service.close_if_attached(wire_id, at).await {
                terminal &= error.kind() == std::io::ErrorKind::ConnectionAborted;
                failure.get_or_insert(error);
            }
        }
        if let Some(error) = failure {
            // Never release a slot with unproved withdrawal. Once only lost
            // associations remain, periodic cleanup cannot make more progress.
            context.policy.lock().unwrap().cleanup_unconfirmed = terminal;
            return Err(control_error(error));
        }
        context.policy.lock().unwrap().effective = false;
        self.settle_modes(&context, at).await?;
        let mut state = self.state.lock().unwrap();
        release_slot(&mut state, &context);
        state.contexts.remove(&id);
        if !state
            .contexts
            .values()
            .any(|other| other.seat == context.seat)
        {
            state.seats.remove(&context.seat);
        }
        Self::changed(&mut state);
        Ok(())
    }
    pub async fn open_service(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        requester: &Master,
        payload: Vec<u8>,
        at: Instant,
    ) -> Result<OwnedFd> {
        if payload.len() > seat_control::MAX_PAYLOAD {
            return Err(Error::invalid("service payload exceeds limit"));
        }
        let context = self.resolve(authority)?;
        check_requester(requester)?;
        let client = self.service(service)?;
        let id = context.id.to_string().parse().expect("canonical UUID");
        client.connect(id, at).await.map_err(|error| {
            control_error(std::io::Error::new(
                error.kind(),
                format!("provider {service}: {error}"),
            ))
        })?;
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        self.resolve(authority)?;
        check_requester(requester)?;
        let operation = Operation::OpenService {
            context: id,
            requester: Requester {
                pid: requester.pid,
                start_time: requester.start_time,
            },
            payload,
        };
        let enabled = {
            let policy = context.policy.lock().unwrap();
            if policy.withdrawing || (policy.graphics_pending && !policy.effective) {
                return Err(Error::new(
                    ErrorKind::NotReady,
                    "VT withdrawal is incomplete",
                ));
            }
            policy.effective
        };
        let reply = client
            .open_service(operation, &context.seat, enabled, at)
            .await
            .map_err(control_error)?;
        if reply.status != Status::Success {
            return Err(status_error(reply.status, &reply.payload));
        }
        // Publication revalidates context lifetime. On failure the reply owns
        // and closes the client endpoint; the provider handles its peer closure.
        self.resolve(authority)?;
        check_requester(requester)?;
        reply.descriptor.ok_or_else(|| {
            Error::new(
                ErrorKind::CriticalFailure,
                "missing service descriptor reply",
            )
        })
    }
    fn facts(&self, context: &Context) -> Result<ContextInfo> {
        context.live()?;
        let foreground =
            context.seat == VT_SEAT && self.state.lock().unwrap().foreground == Some(context.vt);
        let policy = context.policy.lock().unwrap();
        let master = context
            .lifetime
            .master
            .as_ref()
            .expect("all contexts have exact masters");
        Ok(ContextInfo {
            id: context.id,
            seat: context.seat.clone(),
            vt: context.vt,
            master_pid: master.pid,
            master_start_time: master.start_time,
            active: policy.active,
            foreground,
            effective: policy.effective,
        })
    }
    pub fn get_context(&self, id: ContextId) -> Result<ContextInfo> {
        let context = self.context(id)?;
        self.facts(&context)
    }
    pub fn by_master(&self, seat: &str, pid: u32, start: u64) -> Result<ContextInfo> {
        validate_seat(seat).map_err(Error::invalid)?;
        if pid == 0 || pid > i32::MAX as u32 || start == 0 {
            return Err(Error::invalid("invalid master fingerprint"));
        }
        let contexts: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .contexts
            .values()
            .filter(|context| {
                context.seat == seat
                    && context
                        .lifetime
                        .master
                        .as_ref()
                        .is_some_and(|master| master.pid == pid && master.start_time == start)
            })
            .cloned()
            .collect();
        let mut found = None;
        for context in contexts {
            match self.facts(&context) {
                Ok(facts) => {
                    if found.is_some() {
                        return Err(Error::new(
                            ErrorKind::AmbiguousContext,
                            "multiple live contexts for exact master",
                        ));
                    }
                    found = Some(facts);
                }
                Err(Error {
                    kind: ErrorKind::NotAuthorized,
                    ..
                }) => {}
                Err(error) => return Err(error),
            }
        }
        found.ok_or_else(|| Error::new(ErrorKind::NotFound, "no live context for exact master"))
    }
    /// Known context seats and whether the daemon owns any VTs on that seat.
    pub fn list_seats(&self) -> Result<Vec<(String, bool)>> {
        let mut seats = BTreeMap::new();
        if !self.vts.is_empty() {
            seats.insert(VT_SEAT.to_owned(), true);
        }
        for context in self.list_contexts()? {
            seats.entry(context.seat).or_insert(false);
        }
        Ok(seats.into_iter().collect())
    }

    pub fn list_contexts(&self) -> Result<Vec<ContextInfo>> {
        let contexts: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .contexts
            .values()
            .cloned()
            .collect();
        let mut result = Vec::new();
        for context in contexts {
            match self.facts(&context) {
                Ok(facts) => result.push(facts),
                Err(Error {
                    kind: ErrorKind::NotAuthorized,
                    ..
                }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(result)
    }
    /// Bounded read-side observation only; scheduled cleanup is separate.
    pub fn observe_service_losses(&self) -> Result<()> {
        for service in self.services() {
            service.observe_disconnect().map_err(control_error)?;
        }
        Ok(())
    }
    pub fn expired(&self) -> Result<Vec<ContextId>> {
        let mut state = self.state.lock().unwrap();
        let mut ids: BTreeSet<_> = state
            .authorities
            .retire_ready()
            .map_err(authority_error)?
            .into_iter()
            .map(|event| event.context)
            .collect();
        for context in state.contexts.values() {
            if context.policy.lock().unwrap().cleanup_unconfirmed {
                continue;
            }
            if !context
                .lifetime
                .is_alive()
                .map_err(|e| Error::new(ErrorKind::CriticalFailure, e))?
            {
                ids.insert(context.id);
            }
        }
        Ok(ids.into_iter().collect())
    }
    pub async fn release_foreground(&self, at: Instant) -> Result<()> {
        self.foreground(None, at).await?;
        let control = self.vt.as_ref().expect("native release needs VT control");
        control.acknowledge_release().await.map_err(control_error)
    }
    pub async fn foreground(&self, observed: Option<u32>, at: Instant) -> Result<()> {
        let sequence = self.sequence(VT_SEAT);
        let _guard = admission(&sequence, at).await?;
        if observed.is_some_and(|vt| !(1..=63).contains(&vt)) {
            return Err(Error::invalid("invalid observed foreground"));
        }
        let contexts: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .contexts
            .values()
            .filter(|context| context.seat == VT_SEAT)
            .cloned()
            .collect();
        // Withdraw every old effective context before enabling the successor.
        for context in &contexts {
            if needs_withdrawal(context) && observed != Some(context.vt) {
                self.disable(context, at).await?;
                if !context.policy.lock().unwrap().active {
                    release_slot(&mut self.state.lock().unwrap(), context);
                }
            }
        }
        self.state.lock().unwrap().foreground = observed;
        for context in &contexts {
            let eligible = {
                let policy = context.policy.lock().unwrap();
                policy.active
                    && !policy.closing
                    && !policy.effective
                    && !policy.graphics_pending
                    && observed == Some(context.vt)
            };
            if eligible {
                self.enable(context, at).await?;
            }
        }
        Self::changed(&mut self.state.lock().unwrap());
        Ok(())
    }
    pub async fn move_to_foreground(&self, id: ContextId, at: Instant) -> Result<()> {
        let context = self.context(id)?;
        context.live()?;
        if context.seat != VT_SEAT {
            return Err(Error::invalid("non-VT seat has no foreground operation"));
        }
        let vt = self
            .vt
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::NotReady, "native VT owner unavailable"))?;
        seat_control::server::deadline(at, vt.request_switch(context.vt))
            .await
            .map_err(|e| Error::new(ErrorKind::VTActivationFailed, e))?;
        // Do not hold a policy lock while native notices run withdrawal/acquisition.
        while self.state.lock().unwrap().foreground != Some(context.vt) {
            context.live()?;
            if Instant::now() >= at {
                return Err(Error::new(
                    ErrorKind::VTActivationFailed,
                    "kernel foreground observation timed out",
                ));
            }
            async_io::Timer::after(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}
async fn admission<'a>(
    sequence: &'a AsyncMutex<()>,
    at: Instant,
) -> Result<async_lock::MutexGuard<'a, ()>> {
    seat_control::server::deadline(at, async { Ok(sequence.lock().await) })
        .await
        .map_err(|e| Error::new(ErrorKind::Busy, e))
}
fn check_requester(requester: &Master) -> Result<()> {
    if !requester
        .is_alive()
        .map_err(|e| Error::new(ErrorKind::NotAuthorized, e))?
    {
        return Err(Error::new(ErrorKind::NotAuthorized, "requester exited"));
    }
    Ok(())
}
fn authority_error(error: AuthorityError) -> Error {
    Error::new(
        match error {
            AuthorityError::AccessDenied => ErrorKind::NotAuthorized,
            AuthorityError::LimitExceeded => ErrorKind::LimitExceeded,
            _ => ErrorKind::CriticalFailure,
        },
        error,
    )
}
fn control_error(error: std::io::Error) -> Error {
    Error::new(ErrorKind::NotReady, error)
}
fn status_error(status: Status, bytes: &[u8]) -> Error {
    Error::new(
        match status {
            Status::InvalidArgument => ErrorKind::InvalidArgument,
            Status::NotAuthorized => ErrorKind::NotAuthorized,
            Status::NotFound => ErrorKind::NotFound,
            Status::Busy => ErrorKind::Busy,
            Status::LimitExceeded => ErrorKind::LimitExceeded,
            Status::Stopping => ErrorKind::Stopping,
            Status::Unsupported => ErrorKind::Unsupported,
            Status::WithdrawalFailed | Status::CriticalFailure => ErrorKind::CriticalFailure,
            _ => ErrorKind::NotReady,
        },
        String::from_utf8_lossy(bytes),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use seat_control::server::Socket;
    use std::os::fd::AsFd;
    fn manager() -> Manager {
        Manager::new("/nonexistent/no-autostart".into(), BTreeSet::new(), None).unwrap()
    }
    fn budget() -> Instant {
        Instant::now() + Duration::from_secs(1)
    }
    #[test]
    fn arbitrary_empty_seats_and_slot_exclusivity() {
        futures_lite::future::block_on(async {
            let manager = manager();
            let (_authority, a) = manager
                .create_context("seat/empty", 0, Master::current())
                .unwrap();
            let (_other, b) = manager
                .create_context("seat/empty", 0, Master::current())
                .unwrap();
            manager.activate(a, budget()).await.unwrap();
            assert_eq!(
                manager.activate(a, budget()).await.unwrap_err().kind,
                ErrorKind::Busy
            );
            assert_eq!(
                manager.activate(b, budget()).await.unwrap_err().kind,
                ErrorKind::Busy
            );
            assert!(manager.get_context(a).unwrap().effective);
            manager.deactivate(a, budget()).await.unwrap();
            manager.activate(b, budget()).await.unwrap();
            assert!(manager.get_context(b).unwrap().effective);
            manager.remove(a, budget()).await.unwrap();
            assert_eq!(
                manager.get_context(a).unwrap_err().kind,
                ErrorKind::NotFound
            );
        });
    }
    #[test]
    fn exact_master_lookup_is_read_only_and_ambiguity_is_an_error() {
        futures_lite::future::block_on(async {
            let manager = manager();
            let master = Master::current();
            let (authority, id) = manager.create_context("seat-X", 0, master.clone()).unwrap();
            assert_eq!(
                manager
                    .by_master("seat-X", master.pid, master.start_time)
                    .unwrap()
                    .id,
                id
            );
            let (other, _) = manager.create_context("seat-X", 0, master.clone()).unwrap();
            assert_eq!(
                manager
                    .by_master("seat-X", master.pid, master.start_time)
                    .unwrap_err()
                    .kind,
                ErrorKind::AmbiguousContext
            );
            drop(other);
            assert_eq!(
                manager
                    .by_master("seat-X", master.pid, master.start_time)
                    .unwrap()
                    .id,
                id
            );
            drop(authority);
            assert_eq!(
                manager
                    .by_master("seat-X", master.pid, master.start_time)
                    .unwrap_err()
                    .kind,
                ErrorKind::NotFound
            );
            // Readers did not remove either stale record.
            assert_eq!(manager.expired().unwrap().len(), 2);
        });
    }
    #[test]
    fn vt_modes_follow_foreground_and_confirmed_context_cleanup() {
        futures_lite::future::block_on(async {
            use std::sync::atomic::Ordering;
            let vts = BTreeSet::from([7, 8, 9]);
            let (mut owner, fixture) = linux_vt::Owner::synthetic(vts.clone(), 2).unwrap();
            let control = owner.control();
            let manager = Manager::new("/unused".into(), vts, Some(control.clone())).unwrap();
            assert!(fixture.graphics.lock().unwrap().is_empty());
            manager.foreground(Some(2), budget()).await.unwrap();
            let (authority, id) = manager
                .create_context(VT_SEAT, 7, Master::current())
                .unwrap();
            let (_next_authority, next) = manager
                .create_context(VT_SEAT, 7, Master::current())
                .unwrap();
            manager.activate(id, budget()).await.unwrap();
            assert!(fixture.modes.lock().unwrap().is_empty());
            fixture.current.store(7, Ordering::Release);
            manager.foreground(Some(7), budget()).await.unwrap();
            assert!(manager.get_context(id).unwrap().effective);
            assert_eq!(*fixture.graphics.lock().unwrap(), BTreeSet::from([7]));
            fixture.fail_text.store(true, Ordering::Release);
            assert!(manager.release_foreground(budget()).await.is_err());
            assert_eq!(fixture.release_calls.load(Ordering::Acquire), 0);
            assert_eq!(
                manager.activate(next, budget()).await.unwrap_err().kind,
                ErrorKind::Busy
            );
            fixture.fail_text.store(false, Ordering::Release);
            manager.release_foreground(budget()).await.unwrap();
            assert!(fixture.graphics.lock().unwrap().is_empty());
            assert_eq!(fixture.release_calls.load(Ordering::Acquire), 1);
            manager.foreground(Some(9), budget()).await.unwrap();
            assert!(fixture.graphics.lock().unwrap().is_empty());
            manager.foreground(Some(7), budget()).await.unwrap();
            drop(authority);
            assert!(manager.expired().unwrap().contains(&id));
            manager.remove(id, budget()).await.unwrap();
            assert!(fixture.graphics.lock().unwrap().is_empty());
            manager.activate(next, budget()).await.unwrap();
            manager.deactivate(next, budget()).await.unwrap();
            assert_eq!(
                *fixture.modes.lock().unwrap(),
                [
                    (7, true),
                    (7, false),
                    (7, true),
                    (7, false),
                    (7, true),
                    (7, false)
                ]
            );
            control.shutdown().await.unwrap();
            while !owner.join_if_finished().unwrap() {
                futures_lite::future::yield_now().await;
            }
        });
    }
    #[test]
    fn failed_graphics_never_enables_and_unresolved_modes_hold_the_slot() {
        futures_lite::future::block_on(async {
            use std::sync::atomic::Ordering;
            let vts = BTreeSet::from([7]);
            let (mut owner, fixture) = linux_vt::Owner::synthetic(vts.clone(), 7).unwrap();
            let control = owner.control();
            let manager = Manager::new("/unused".into(), vts, Some(control.clone())).unwrap();
            manager.foreground(Some(7), budget()).await.unwrap();
            let (_authority, id) = manager
                .create_context(VT_SEAT, 7, Master::current())
                .unwrap();
            let (_other_authority, other) = manager
                .create_context(VT_SEAT, 7, Master::current())
                .unwrap();
            fixture.fail_graphics.store(true, Ordering::Release);
            fixture.fail_text.store(true, Ordering::Release);
            assert!(manager.activate(id, budget()).await.is_err());
            let facts = manager.get_context(id).unwrap();
            assert!(!facts.active && !facts.effective);
            assert_eq!(
                manager.activate(other, budget()).await.unwrap_err().kind,
                ErrorKind::Busy
            );
            fixture.fail_text.store(false, Ordering::Release);
            manager.remove(id, budget()).await.unwrap();
            fixture.fail_graphics.store(false, Ordering::Release);
            manager.activate(other, budget()).await.unwrap();
            manager.remove(other, budget()).await.unwrap();
            control.shutdown().await.unwrap();
            while !owner.join_if_finished().unwrap() {
                futures_lite::future::yield_now().await;
            }
        });
    }
    #[test]
    fn expired_admission_never_activates_later() {
        futures_lite::future::block_on(async {
            let manager = manager();
            let (_authority, id) = manager
                .create_context("seat-A", 0, Master::current())
                .unwrap();
            assert_eq!(
                manager.activate(id, Instant::now()).await.unwrap_err().kind,
                ErrorKind::Busy
            );
            assert!(!manager.get_context(id).unwrap().active);
            manager.activate(id, budget()).await.unwrap();
        });
    }
    // Run with `--ignored` as root in a private mount namespace with tmpfs /run.
    fn provider_fixture() -> (tempfile::TempDir, Manager) {
        let root = tempfile::Builder::new()
            .prefix("provider-test-")
            .tempdir_in("/run")
            .unwrap();
        let manifests = root.path().join("manifests");
        std::fs::create_dir(&manifests).unwrap();
        for name in ["late", "ready", "bad"] {
            std::fs::write(
                manifests.join(name),
                root.path()
                    .join(name)
                    .join("sock")
                    .as_os_str()
                    .as_encoded_bytes(),
            )
            .unwrap();
        }
        let mut manager = Manager::new(manifests, BTreeSet::new(), None).unwrap();
        // Model VT policy without claiming real VTs.
        manager.vts.extend([7, 8]);
        (root, manager)
    }

    async fn serve_opens(listener: &std::os::unix::net::UnixListener, enabled: bool, count: usize) {
        let (stream, _) = listener.accept().unwrap();
        let mut socket = Socket::new(stream).unwrap();
        let introduce = socket.receive().await.unwrap();
        assert!(
            matches!(introduce.operation().unwrap(), Operation::OpenContext { enabled: e, .. } if e == enabled)
        );
        socket
            .send(introduce.response(Status::Success, vec![], None).unwrap())
            .await
            .unwrap();
        for _ in 0..count {
            let open = socket.receive().await.unwrap();
            assert!(matches!(
                open.operation().unwrap(),
                Operation::OpenService { .. }
            ));
            let (a, _b) = std::os::unix::net::UnixStream::pair().unwrap();
            socket
                .send(
                    open.response(Status::Success, vec![], Some(a.into()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }
    }

    #[test]
    #[ignore = "requires root in a private namespace with disposable /run"]
    fn vt_release_requires_confirmed_provider_withdrawal() {
        use futures_lite::future::{block_on, zip};
        use std::os::unix::net::UnixListener;
        use std::sync::atomic::Ordering;
        let (root, mut manager) = provider_fixture();
        let (mut owner, fixture) = linux_vt::Owner::synthetic(manager.vts.clone(), 7).unwrap();
        let control = owner.control();
        manager.vt = Some(control.clone());
        let dir = root.path().join("ready");
        std::fs::create_dir(&dir).unwrap();
        let listener = UnixListener::bind(dir.join("sock")).unwrap();
        let requester = Master::current();
        let (authority, id) = manager
            .create_context(VT_SEAT, 7, requester.clone())
            .unwrap();
        block_on(async {
            manager.foreground(Some(7), budget()).await.unwrap();
            let client = async {
                manager
                    .open_service("ready", authority.as_fd(), &requester, vec![], budget())
                    .await
                    .unwrap();
                manager.activate(id, budget()).await.unwrap();
                assert!(manager.release_foreground(budget()).await.is_err());
                assert!(manager.remove(id, budget()).await.is_err());
                assert_eq!(fixture.release_calls.load(Ordering::Acquire), 0);
                assert_eq!(*fixture.modes.lock().unwrap(), [(7, true)]);
            };
            let provider = async {
                // Connect waits on a root listener; accept only after the client has connected.
                let (stream, _) = listener.accept().unwrap();
                let mut socket = Socket::new(stream).unwrap();
                let open = socket.receive().await.unwrap();
                assert!(matches!(
                    open.operation().unwrap(),
                    Operation::OpenContext { enabled: false, .. }
                ));
                socket
                    .send(open.response(Status::Success, vec![], None).unwrap())
                    .await
                    .unwrap();
                let service = socket.receive().await.unwrap();
                let (fd, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
                socket
                    .send(
                        service
                            .response(Status::Success, vec![], Some(fd.into()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let enable = socket.receive().await.unwrap();
                assert!(matches!(
                    enable.operation().unwrap(),
                    Operation::EnableContext(_)
                ));
                assert!(fixture.graphics.lock().unwrap().contains(&7));
                socket
                    .send(enable.response(Status::Success, vec![], None).unwrap())
                    .await
                    .unwrap();
                let disable = socket.receive().await.unwrap();
                assert!(matches!(
                    disable.operation().unwrap(),
                    Operation::DisableContext(_)
                ));
                assert!(fixture.graphics.lock().unwrap().contains(&7));
                socket
                    .send(
                        disable
                            .response(Status::WithdrawalFailed, b"fixture".to_vec(), None)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
            };
            zip(client, provider).await;
            // Tear down synthetic state only; no host VT was opened by the fixture.
            control.shutdown().await.unwrap();
            while !owner.join_if_finished().unwrap() {
                futures_lite::future::yield_now().await;
            }
        });
    }

    #[test]
    #[ignore = "requires root in a private namespace with disposable /run"]
    fn lazy_connect_does_not_block_foreground_or_other_provider() {
        use futures_lite::future::{block_on, poll_once, zip};
        use std::os::unix::net::UnixListener;
        let (root, mut manager) = provider_fixture();
        let (mut owner, _) = linux_vt::Owner::synthetic(manager.vts.clone(), 7).unwrap();
        manager.vt = Some(owner.control());
        let requester = Master::current();
        let (authority, id) = manager
            .create_context(VT_SEAT, 7, requester.clone())
            .unwrap();
        let at = Instant::now() + Duration::from_secs(3);
        block_on(async {
            manager.foreground(Some(7), at).await.unwrap();
            manager.activate(id, at).await.unwrap();
            let mut first = std::pin::pin!(manager.open_service(
                "late",
                authority.as_fd(),
                &requester,
                vec![],
                at
            ));
            let mut second = std::pin::pin!(manager.open_service(
                "late",
                authority.as_fd(),
                &requester,
                vec![],
                at
            ));
            assert!(poll_once(first.as_mut()).await.is_none());
            assert!(poll_once(second.as_mut()).await.is_none());
            manager.foreground(Some(8), budget()).await.unwrap();
            let ready = root.path().join("ready");
            std::fs::create_dir(&ready).unwrap();
            let listener = UnixListener::bind(ready.join("sock")).unwrap();
            let (result, ()) = zip(
                manager.open_service("ready", authority.as_fd(), &requester, vec![], at),
                serve_opens(&listener, false, 1),
            )
            .await;
            result.unwrap();
            let late = root.path().join("late");
            std::fs::create_dir(&late).unwrap();
            let stale = late.join("sock");
            drop(UnixListener::bind(&stale).unwrap());
            async_io::Timer::after(Duration::from_millis(60)).await;
            assert!(poll_once(first.as_mut()).await.is_none());
            std::fs::remove_file(&stale).unwrap();
            let listener = UnixListener::bind(stale).unwrap();
            let ((one, two), ()) = zip(zip(first, second), async {
                let listener = async_io::Async::new(listener).unwrap();
                listener.readable().await.unwrap();
                serve_opens(listener.get_ref(), false, 2).await;
                assert_eq!(
                    listener.get_ref().accept().unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
            })
            .await;
            one.unwrap();
            two.unwrap();
            owner.control().shutdown().await.unwrap();
        });
        while !owner.join_if_finished().unwrap() {
            std::thread::yield_now();
        }
    }

    #[test]
    #[ignore = "requires root in a private namespace with disposable /run"]
    fn lazy_connect_rechecks_authority_and_bounds_waits() {
        use futures_lite::future::{block_on, poll_once};
        use std::os::unix::net::UnixListener;
        let (root, manager) = provider_fixture();
        let requester = Master::current();
        let (authority, id) = manager
            .create_context("seat-A", 0, requester.clone())
            .unwrap();
        block_on(async {
            let open =
                |name, at| manager.open_service(name, authority.as_fd(), &requester, vec![], at);
            assert_eq!(
                open("unknown", budget()).await.unwrap_err().kind,
                ErrorKind::NotFound
            );
            std::os::unix::fs::symlink("late", root.path().join("bad")).unwrap();
            let err = open("bad", budget()).await.unwrap_err();
            assert!(err.text.contains("unsafe root directory chain"));
            let err = open("late", Instant::now() + Duration::from_millis(60))
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::NotReady);
            assert!(err.text.contains("provider late") && err.text.contains("deadline"));
            let mut pending = std::pin::pin!(open("late", budget()));
            assert!(poll_once(pending.as_mut()).await.is_none());
            manager.remove(id, budget()).await.unwrap();
            let late = root.path().join("late");
            std::fs::create_dir(&late).unwrap();
            let listener = UnixListener::bind(late.join("sock")).unwrap();
            assert_eq!(pending.await.unwrap_err().kind, ErrorKind::NotAuthorized);
            let (accepted, _) = listener.accept().unwrap();
            assert!(
                !Socket::new(accepted)
                    .unwrap()
                    .idle_connection_lost()
                    .unwrap()
            );
        });
    }

    #[test]
    #[ignore = "requires root in a private namespace with disposable /run"]
    fn lazy_connect_shares_exchange_deadline_and_does_not_replay() {
        use futures_lite::future::{block_on, poll_once, zip};
        use std::os::unix::net::UnixListener;
        let (root, manager) = provider_fixture();
        let requester = Master::current();
        let (authority, _) = manager
            .create_context("seat-A", 0, requester.clone())
            .unwrap();
        block_on(async {
            let at = Instant::now() + Duration::from_millis(350);
            let open = |at| manager.open_service("late", authority.as_fd(), &requester, vec![], at);
            let mut pending = std::pin::pin!(open(at));
            assert!(poll_once(pending.as_mut()).await.is_none());
            async_io::Timer::after(Duration::from_millis(150)).await;
            let late = root.path().join("late");
            std::fs::create_dir(&late).unwrap();
            let listener =
                async_io::Async::new(UnixListener::bind(late.join("sock")).unwrap()).unwrap();
            let (result, ()) = zip(pending, async {
                use seat_control::server::deadline;
                let (stream, _) = deadline(at, listener.accept()).await.unwrap();
                let mut socket = Socket::new(stream.into_inner().unwrap()).unwrap();
                let introduce = deadline(at, socket.receive()).await.unwrap();
                assert!(matches!(
                    introduce.operation().unwrap(),
                    Operation::OpenContext { .. }
                ));
                socket
                    .send(introduce.response(Status::Success, vec![], None).unwrap())
                    .await
                    .unwrap();
                let frame = deadline(at, socket.receive()).await.unwrap();
                assert!(matches!(
                    frame.operation().unwrap(),
                    Operation::OpenService { .. }
                ));
                // The frame was received, but its outcome cannot be determined.
                let error = deadline(at + Duration::from_millis(125), socket.receive())
                    .await
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
            })
            .await;
            assert_eq!(result.unwrap_err().kind, ErrorKind::NotReady);
            let error = open(budget()).await.unwrap_err();
            assert!(error.text.contains("cleanup is unconfirmed"));
            assert_eq!(
                listener.get_ref().accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        });
    }

    #[test]
    #[ignore = "requires root and Python in a private namespace with disposable /run"]
    fn lazy_connect_rejects_nonroot_peer() {
        use std::{
            io::{BufRead, BufReader},
            os::unix::{fs::PermissionsExt, process::CommandExt},
            process::{Command, Stdio},
        };
        let (root, manager) = provider_fixture();
        let requester = Master::current();
        let (authority, _) = manager
            .create_context("seat-A", 0, requester.clone())
            .unwrap();
        let staging = root.path().join("staging");
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir(&staging).unwrap();
        std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o777)).unwrap();
        let mut child = Command::new("python3")
            .args(["-uc", "import socket, sys; s=socket.socket(socket.AF_UNIX); s.bind(sys.argv[1]); s.listen(); print('ready'); sys.stdin.read()"])
            .arg(staging.join("sock")).uid(65534).gid(65534)
            .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, "ready\n");
        let bad = root.path().join("bad");
        std::fs::create_dir(&bad).unwrap();
        std::fs::rename(staging.join("sock"), bad.join("sock")).unwrap();
        let error = futures_lite::future::block_on(manager.open_service(
            "bad",
            authority.as_fd(),
            &requester,
            vec![],
            budget(),
        ))
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::NotReady);
        assert!(!error.text.contains("deadline"), "{error}");
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn vt_validation_and_non_vt_foreground_are_explicit() {
        futures_lite::future::block_on(async {
            let manager = manager();
            assert!(
                manager
                    .create_context("seat0", 1, Master::current())
                    .is_err()
            );
            assert!(
                manager
                    .create_context("seat-A", 1, Master::current())
                    .is_err()
            );
            let (_authority, id) = manager
                .create_context("seat-A", 0, Master::current())
                .unwrap();
            assert_eq!(
                manager
                    .move_to_foreground(id, budget())
                    .await
                    .unwrap_err()
                    .kind,
                ErrorKind::InvalidArgument
            );
        });
    }
}
