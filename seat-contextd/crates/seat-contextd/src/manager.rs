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

pub const VT_SEAT: &str = "seat0";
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
                authorities: Authorities::new(
                    seat_control::MAX_CONTEXTS,
                    seat_control::MAX_CONTEXTS,
                )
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
    async fn enable(&self, context: &Context, at: Instant) -> Result<()> {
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
        let id = context.id.to_string().parse().expect("canonical UUID");
        for service in self.services() {
            service
                .update_if_attached(Operation::DisableContext(id), at)
                .await
                .map_err(control_error)?;
        }
        context.policy.lock().unwrap().effective = false;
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
        if self.eligible(&context) {
            self.enable(&context, at).await?;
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
        if context.policy.lock().unwrap().effective {
            self.disable(&context, at).await?;
        }
        context.policy.lock().unwrap().active = false;
        let mut state = self.state.lock().unwrap();
        state.active.remove(&(context.seat.clone(), context.vt));
        Self::changed(&mut state);
        Ok(())
    }
    pub async fn remove_authority(&self, authority: BorrowedFd<'_>, at: Instant) -> Result<()> {
        let id = self
            .state
            .lock()
            .unwrap()
            .authorities
            .resolve_removal(authority)
            .map_err(authority_error)?;
        if !self.state.lock().unwrap().contexts.contains_key(&id) {
            return Ok(());
        }
        self.remove(id, at).await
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
        let wire_id = id.to_string().parse().expect("canonical UUID");
        for service in self.services() {
            service
                .close_if_attached(wire_id, at)
                .await
                .map_err(control_error)?;
        }
        context.policy.lock().unwrap().effective = false;
        let mut state = self.state.lock().unwrap();
        state.active.remove(&(context.seat.clone(), context.vt));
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
    pub async fn open(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        requester: Requester,
        payload: Vec<u8>,
        connection: bool,
        at: Instant,
    ) -> Result<(ContextId, Option<OwnedFd>)> {
        if payload.len() > seat_control::MAX_PAYLOAD {
            return Err(Error::invalid("service payload exceeds limit"));
        }
        let context = self.resolve(authority)?;
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        context.live()?;
        let client = self.service(service)?;
        let id = context.id.to_string().parse().expect("canonical UUID");
        let operation = if connection {
            Operation::OpenConnection {
                context: id,
                requester,
                payload,
            }
        } else {
            Operation::OpenAccess {
                context: id,
                requester,
                payload,
            }
        };
        let enabled = context.policy.lock().unwrap().effective;
        let reply = client
            .request(operation, &context.seat, enabled, at)
            .await
            .map_err(control_error)?;
        if reply.status != Status::Success {
            return Err(status_error(reply.status, &reply.payload));
        }
        // Publication must revalidate master/context lifetime. Dropping a failed
        // connection reply closes its endpoint; opaque accesses remain bounded
        // subdaemon-owned work until context cleanup (no blind retry).
        context.live()?;
        let uuid = uuid_from_payload(&reply.payload)?;
        if connection != reply.descriptor.is_some() {
            return Err(Error::new(
                ErrorKind::CriticalFailure,
                "invalid resource descriptor reply",
            ));
        }
        Ok((uuid, reply.descriptor))
    }
    pub async fn close_access(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        access: ContextId,
        at: Instant,
    ) -> Result<()> {
        let context = self.resolve(authority)?;
        let sequence = self.sequence(&context.seat);
        let _guard = admission(&sequence, at).await?;
        context.live()?;
        let client = self.service(service)?;
        let id = context.id.to_string().parse().expect("canonical UUID");
        let enabled = context.policy.lock().unwrap().effective;
        let reply = client
            .request(
                Operation::CloseAccess {
                    context: id,
                    access: access.to_string().parse().expect("canonical UUID"),
                },
                &context.seat,
                enabled,
                at,
            )
            .await
            .map_err(control_error)?;
        if reply.status != Status::Success {
            return Err(status_error(reply.status, &reply.payload));
        }
        if !reply.payload.is_empty() {
            return Err(Error::new(
                ErrorKind::CriticalFailure,
                "unexpected access-close reply",
            ));
        }
        Ok(())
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
            if context.policy.lock().unwrap().effective && observed != Some(context.vt) {
                self.disable(context, at).await?;
            }
        }
        self.state.lock().unwrap().foreground = observed;
        for context in &contexts {
            let eligible = {
                let policy = context.policy.lock().unwrap();
                policy.active
                    && !policy.closing
                    && !policy.effective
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
fn uuid_from_payload(bytes: &[u8]) -> Result<ContextId> {
    if bytes.len() != 16 {
        return Err(Error::new(
            ErrorKind::CriticalFailure,
            "invalid resource UUID reply length",
        ));
    }
    let mut text = String::with_capacity(36);
    use std::fmt::Write;
    for (index, byte) in bytes.iter().enumerate() {
        if [4, 6, 8, 10].contains(&index) {
            text.push('-');
        }
        write!(text, "{byte:02x}").unwrap();
    }
    text.parse()
        .map_err(|_| Error::new(ErrorKind::CriticalFailure, "invalid resource UUID reply"))
}

#[cfg(test)]
mod tests {
    use super::*;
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
            let (authority, a) = manager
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
            manager
                .remove_authority(authority.as_fd(), budget())
                .await
                .unwrap();
            manager
                .remove_authority(authority.as_fd(), budget())
                .await
                .unwrap();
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
