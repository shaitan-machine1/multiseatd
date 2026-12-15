// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    identity::Identity,
    linux::{Effects, Outcome},
};
use seat_control::{
    Operation as Control, Requester, Status,
    lifecycle::{Association, Contexts, Lease, ServiceLifetime},
};
use seat_power::{Event, InhibitorRecord, Operation, Snapshot};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
pub struct Error {
    pub name: &'static str,
    pub text: String,
}
pub type Result<T> = std::result::Result<T, Error>;
pub fn err(name: &'static str, text: impl ToString) -> Error {
    Error {
        name,
        text: text.to_string(),
    }
}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        err("Failed", e)
    }
}
impl From<Status> for Error {
    fn from(e: Status) -> Self {
        err(
            match e {
                Status::NotFound => "NotFound",
                Status::NotAuthorized => "NotAuthorized",
                Status::Busy => "Busy",
                Status::LimitExceeded => "LimitExceeded",
                Status::Stopping => "Stopping",
                _ => "InvalidArgument",
            },
            format!("control: {e:?}"),
        )
    }
}
pub fn categories(what: &str) -> Result<u8> {
    match what {
        "sleep" => Ok(1),
        "shutdown" => Ok(2),
        "sleep:shutdown" => Ok(3),
        _ => Err(err(
            "InvalidArgument",
            "expected sleep, shutdown or sleep:shutdown",
        )),
    }
}
pub fn category_string(n: u8) -> String {
    match n {
        1 => "sleep",
        2 => "shutdown",
        3 => "sleep:shutdown",
        _ => "",
    }
    .into()
}
struct Access {
    context: Uuid,
    lease: Lease,
    identity: Identity,
    lifetime: ServiceLifetime,
}
impl Access {
    fn live(&self) -> bool {
        self.lease.is_alive() && self.lifetime.is_alive() && self.identity.alive().unwrap_or(false)
    }
}
enum Owner {
    Access(Requester),
    Root,
}
struct Inhibitor {
    owner: Owner,
    observer: UnixStream,
    what: u8,
    delay: bool,
    who: String,
    why: String,
    origin: (u32, u32), // Display metadata only; never used for authorization.
}
struct Transition {
    operation: Operation,
    deadline: Instant,
    captured: BTreeSet<Uuid>,
    started: bool,
    handoff: bool,
}
pub struct Core {
    contexts: Contexts,
    accesses: BTreeMap<Requester, Access>,
    inhibitors: BTreeMap<Uuid, Inhibitor>,
    effects: Arc<dyn Effects>,
    delay: Duration,
    transition: Option<Transition>,
    worker: std::sync::mpsc::SyncSender<Operation>,
    completed: async_channel::Receiver<io::Result<Outcome>>,
    pub events: Vec<Event>,
    pub changed: bool,
    pub lid_closed: Option<bool>,
    // Bounded terminal IDs prevent accidental same-association resurrection.
    closed: BTreeSet<(Association, Uuid)>,
}
impl Core {
    pub fn new(effects: Arc<dyn Effects>, delay: Duration) -> io::Result<Self> {
        if delay > Duration::from_secs(60) {
            return Err(io::Error::other("delay limit must be <=60s"));
        }
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let (done, completed) = async_channel::bounded(1);
        let backend = effects.clone();
        std::thread::Builder::new()
            .name("seat-power-effect".into())
            .spawn(move || {
                while let Ok(op) = rx.recv() {
                    if done.send_blocking(backend.execute(op)).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            contexts: Contexts::new(4096).unwrap(),
            accesses: BTreeMap::new(),
            inhibitors: BTreeMap::new(),
            effects,
            delay,
            transition: None,
            worker: tx,
            completed,
            events: Vec::new(),
            changed: false,
            lid_closed: None,
            closed: BTreeSet::new(),
        })
    }
    pub fn control(
        &mut self,
        association: Association,
        op: Control,
    ) -> std::result::Result<Option<OwnedFd>, Status> {
        let context = op.context();
        match op {
            Control::OpenContext {
                context,
                seat,
                enabled,
            } => {
                if self.closed.contains(&(association, context)) {
                    return Err(Status::Stopping);
                }
                self.contexts.open(association, context, &seat, enabled)?;
                Ok(None)
            }
            Control::OpenService {
                context,
                requester,
                payload,
            } => {
                if !payload.is_empty() {
                    return Err(Status::InvalidArgument);
                }
                let lease = self.contexts.get(association, context)?;
                self.reap_accesses();
                if self.accesses.contains_key(&requester) {
                    return Err(Status::Busy);
                }
                if self.accesses.len() >= 4096
                    || self
                        .accesses
                        .values()
                        .filter(|a| a.context == context)
                        .count()
                        >= 4096
                {
                    return Err(Status::LimitExceeded);
                }
                let identity = Identity::forwarded(requester).map_err(|_| Status::NotAuthorized)?;
                // Disabled contexts remain fully power-authorized.
                if !lease.is_alive() || !identity.alive().map_err(|_| Status::NotAuthorized)? {
                    return Err(Status::Stopping);
                }
                let (lifetime, fd) = ServiceLifetime::pair().map_err(|_| Status::NotReady)?;
                self.accesses.insert(
                    requester,
                    Access {
                        context,
                        lease,
                        identity,
                        lifetime,
                    },
                );
                Ok(Some(fd))
            }
            Control::EnableContext(_) => {
                self.contexts.commit_enable(association, context)?;
                Ok(None)
            }
            Control::DisableContext(_) => {
                self.contexts.begin_disable(association, context)?;
                Ok(None)
            }
            Control::CloseContext(_) => {
                if self.closed.contains(&(association, context)) {
                    return Ok(None);
                }
                self.contexts.begin_close(association, context)?;
                self.cleanup_context(context);
                self.contexts.commit_close(association, context)?;
                if self.closed.len() >= 4096 {
                    self.closed.pop_first();
                }
                self.closed.insert((association, context));
                Ok(None)
            }
        }
    }
    pub fn disconnect(&mut self, association: Association) {
        for id in self.contexts.disconnect(association) {
            self.cleanup_context(id);
            self.contexts
                .commit_close(association, id)
                .expect("closed own context");
        }
        self.closed.retain(|(a, _)| *a != association);
    }
    fn cleanup_context(&mut self, context: Uuid) {
        let ids: Vec<_> = self
            .accesses
            .iter()
            .filter(|(_, a)| a.context == context)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            self.remove_access(id);
        }
    }
    fn remove_access(&mut self, id: Requester) {
        self.accesses.remove(&id);
        let before = self.inhibitors.len();
        self.inhibitors
            .retain(|_, i| !matches!(i.owner,Owner::Access(a)if a==id));
        self.changed |= before != self.inhibitors.len();
    }
    pub fn authorize(&self, sender: &Identity) -> Result<Requester> {
        let key = sender.requester;
        let access = self
            .accesses
            .get(&key)
            .filter(|access| access.live())
            .ok_or_else(|| err("NotAuthorized", "no live power grant for D-Bus sender"))?;
        if !access.identity.matches(sender)? {
            return Err(err(
                "NotAuthorized",
                "bus sender does not match power grant",
            ));
        }
        Ok(key)
    }
    pub fn capability(&self, operation: Operation) -> Result<&'static str> {
        if !self.effects.supported(operation)? {
            return Ok("na");
        }
        Ok("yes")
    }
    pub fn request(
        &mut self,
        operation: Operation,
        override_blocks: bool,
        now: Instant,
    ) -> Result<()> {
        self.reap()?;
        if override_blocks && operation != Operation::PowerOff {
            return Err(err(
                "InvalidArgument",
                "only poweroff can override block inhibitors",
            ));
        }
        if self.transition.is_some() {
            return Err(err("Busy", "a machine operation is already admitted"));
        }
        if !self.effects.supported(operation)? {
            return Err(err("NotSupported", "operation is unavailable"));
        }
        if !override_blocks
            && self
                .inhibitors
                .values()
                .any(|i| !i.delay && i.what & operation.category() != 0)
        {
            return Err(err("Inhibited", "matching block inhibitor"));
        }
        let captured = self
            .inhibitors
            .iter()
            .filter(|(_, i)| i.delay && i.what & operation.category() != 0)
            .map(|(id, _)| *id)
            .collect();
        self.transition = Some(Transition {
            operation,
            deadline: now + self.delay,
            captured,
            started: false,
            handoff: false,
        });
        self.events.push(Event::ActionStarting(operation));
        self.changed = true;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn inhibit(
        &mut self,
        access: Option<Requester>,
        identity: &Identity,
        uid: u32,
        what: &str,
        who: &str,
        why: &str,
        mode: &str,
    ) -> Result<OwnedFd> {
        self.inhibit_for(access, identity, uid, what, who, why, mode, None)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn inhibit_for(
        &mut self,
        access: Option<Requester>,
        identity: &Identity,
        uid: u32,
        what: &str,
        who: &str,
        why: &str,
        mode: &str,
        origin: Option<(u32, u32)>,
    ) -> Result<OwnedFd> {
        if origin.is_some() && (uid != 0 || access.is_some()) {
            return Err(err(
                "NotAuthorized",
                "forwarded metadata requires System route",
            ));
        }
        if origin.is_some_and(|(uid, pid)| uid == u32::MAX || pid == 0 || pid > i32::MAX as u32) {
            return Err(err("InvalidArgument", "invalid inhibitor origin"));
        }
        if self.inhibitors.len() >= 4096 {
            return Err(err("LimitExceeded", "inhibitor limit"));
        }
        let what = categories(what)?;
        let delay = match mode {
            "block" => false,
            "delay" => true,
            _ => return Err(err("InvalidArgument", "invalid inhibitor mode")),
        };
        if who.len() > 256
            || why.len() > 1024
            || who.chars().any(char::is_control)
            || why.chars().any(char::is_control)
        {
            return Err(err("InvalidArgument", "invalid inhibitor labels"));
        }
        if self
            .transition
            .as_ref()
            .is_some_and(|t| t.operation.category() & what != 0)
        {
            return Err(err(
                "Busy",
                "matching preparation already admitted; no retroactive inhibition",
            ));
        }
        let owner = if let Some(id) = access {
            if self.authorize(identity)? != id {
                return Err(err("NotAuthorized", "bus sender does not own grant"));
            }
            Owner::Access(id)
        } else {
            if uid != 0 {
                return Err(err("NotAuthorized", "verified root required"));
            }
            Owner::Root
        };
        let (observer, holder) = UnixStream::pair()?;
        observer.set_nonblocking(true)?;
        self.inhibitors.insert(
            Uuid::now_v7(),
            Inhibitor {
                owner,
                observer,
                what,
                delay,
                who: who.into(),
                why: why.into(),
                origin: origin.unwrap_or((uid, identity.requester.pid)),
            },
        );
        self.changed = true;
        Ok(holder.into())
    }
    pub fn list_inhibitors(&self) -> Vec<InhibitorRecord> {
        self.inhibitors
            .values()
            .map(|i| {
                (
                    category_string(i.what),
                    i.who.clone(),
                    i.why.clone(),
                    if i.delay { "delay" } else { "block" }.into(),
                )
            })
            .collect()
    }
    pub fn inhibitor_details(&self) -> Vec<(String, String, String, String, u32, u32)> {
        self.inhibitors
            .values()
            .map(|i| {
                (
                    category_string(i.what),
                    i.who.clone(),
                    i.why.clone(),
                    if i.delay { "delay" } else { "block" }.into(),
                    i.origin.0,
                    i.origin.1,
                )
            })
            .collect()
    }
    fn reap_accesses(&mut self) {
        let dead: Vec<_> = self
            .accesses
            .iter()
            .filter(|(_, a)| !a.live())
            .map(|(id, _)| *id)
            .collect();
        for id in dead {
            self.remove_access(id);
        }
    }
    fn reap(&mut self) -> Result<()> {
        self.reap_accesses();
        let before = self.inhibitors.len();
        self.inhibitors.retain(|_, i| {
            let mut b = 0u8;
            let n = unsafe {
                libc::recv(
                    i.observer.as_raw_fd(),
                    (&mut b as *mut u8).cast(),
                    1,
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            // EOF releases. Unexpected application data invalidates a misuse, it
            // cannot leave unread data causing a busy loop. EINTR retries next tick.
            n < 0
                && matches!(
                    io::Error::last_os_error().raw_os_error(),
                    Some(libc::EAGAIN | libc::EINTR)
                )
        });
        self.changed |= before != self.inhibitors.len();
        Ok(())
    }
    pub fn tick(&mut self, now: Instant) -> Result<()> {
        self.reap()?;
        if let Some(t) = &mut self.transition {
            if !t.started
                && (now >= t.deadline
                    || t.captured
                        .iter()
                        .all(|id| !self.inhibitors.contains_key(id)))
            {
                self.worker
                    .try_send(t.operation)
                    .map_err(|e| err("Failed", e))?;
                t.started = true;
            }
            if t.started
                && !t.handoff
                && let Ok(result) = self.completed.try_recv()
            {
                match result {
                    Ok(Outcome::InitHandoff) => t.handoff = true,
                    other => {
                        if let Err(e) = other {
                            eprintln!("seat-powerd: admitted {} failed: {e}", t.operation.method());
                        }
                        self.events.push(Event::ActionStopped(t.operation));
                        self.transition = None;
                        self.changed = true;
                    }
                }
            }
        }
        Ok(())
    }
    pub fn snapshot(&self) -> Snapshot {
        let summary = |delay| {
            category_string(
                self.inhibitors
                    .values()
                    .filter(|i| i.delay == delay)
                    .fold(0, |all, i| all | i.what),
            )
        };
        Snapshot {
            preparing_for_sleep: self
                .transition
                .as_ref()
                .is_some_and(|t| t.operation == Operation::Suspend),
            preparing_for_shutdown: self
                .transition
                .as_ref()
                .is_some_and(|t| t.operation != Operation::Suspend),
            inhibit_delay_max_usec: self.delay.as_micros() as u64,
            block_inhibited: summary(false),
            delay_inhibited: summary(true),
            lid_closed: self.lid_closed,
        }
    }
    pub fn set_lid(&mut self, value: Option<bool>) {
        if self.lid_closed != value {
            self.lid_closed = value;
            self.changed = true;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Fake {
        executed: std::sync::atomic::AtomicUsize,
        fail: bool,
    }
    impl Effects for Fake {
        fn supported(&self, _: Operation) -> io::Result<bool> {
            Ok(true)
        }
        fn execute(&self, _: Operation) -> io::Result<Outcome> {
            self.executed
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                Err(io::Error::other("recorded failure"))
            } else {
                Ok(Outcome::Resumed)
            }
        }
    }
    fn identity() -> Identity {
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        let start = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .nth(19)
            .unwrap()
            .parse()
            .unwrap();
        Identity::forwarded(Requester {
            pid: std::process::id(),
            start_time: start,
        })
        .unwrap()
    }
    fn setup(fail: bool) -> (Core, Arc<Fake>, Uuid, OwnedFd, Identity) {
        let f = Arc::new(Fake {
            executed: 0.into(),
            fail,
        });
        let mut c = Core::new(f.clone(), Duration::from_millis(30)).unwrap();
        let context = Uuid::now_v7();
        c.control(
            Association(1),
            Control::OpenContext {
                context,
                seat: "seat-empty".into(),
                enabled: false,
            },
        )
        .unwrap();
        let i = identity();
        let fd = c
            .control(
                Association(1),
                Control::OpenService {
                    context,
                    requester: i.requester,
                    payload: vec![],
                },
            )
            .unwrap()
            .unwrap();
        (c, f, context, fd, i)
    }
    fn settle(c: &mut Core) {
        for _ in 0..200 {
            c.tick(Instant::now()).unwrap();
            if c.transition.is_none() {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("operation did not settle");
    }
    #[test]
    fn disabled_context_and_one_live_grant_per_exact_process() {
        let (mut c, _, context, fd, i) = setup(false);
        assert_eq!(c.authorize(&i).unwrap(), i.requester);
        let other = Uuid::now_v7();
        c.control(
            Association(1),
            Control::OpenContext {
                context: other,
                seat: "seat-other".into(),
                enabled: true,
            },
        )
        .unwrap();
        let open = Control::OpenService {
            context: other,
            requester: i.requester,
            payload: vec![],
        };
        assert_eq!(
            c.control(Association(1), open.clone()).unwrap_err(),
            Status::Busy
        );
        let duplicate = fd.try_clone().unwrap();
        drop(fd);
        assert!(c.authorize(&i).is_ok());
        let _inhibitor = c
            .inhibit(Some(i.requester), &i, 1000, "sleep", "test", "why", "block")
            .unwrap();
        drop(duplicate);
        assert!(c.authorize(&i).is_err());
        let _replacement = c.control(Association(1), open).unwrap().unwrap();
        assert!(c.inhibitors.is_empty());
        c.control(Association(1), Control::DisableContext(other))
            .unwrap();
        assert!(c.authorize(&i).is_ok());
        c.control(Association(1), Control::CloseContext(other))
            .unwrap();
        assert!(c.authorize(&i).is_err());
        c.control(Association(1), Control::CloseContext(context))
            .unwrap();
        assert_eq!(
            c.control(
                Association(1),
                Control::OpenContext {
                    context,
                    seat: "seat-empty".into(),
                    enabled: false,
                }
            )
            .unwrap_err(),
            Status::Stopping
        );
    }
    #[test]
    fn block_root_override_delay_and_survival() {
        let (mut c, f, context, _service, i) = setup(true);
        let access = i.requester;
        let block = c
            .inhibit(Some(access), &i, 1000, "shutdown", "test", "why", "block")
            .unwrap();
        assert_eq!(c.capability(Operation::PowerOff).unwrap(), "yes");
        assert!(
            c.request(Operation::PowerOff, false, Instant::now())
                .is_err()
        );
        assert!(c.request(Operation::Reboot, true, Instant::now()).is_err());
        assert!(c.events.is_empty());
        let delay = c
            .inhibit(Some(access), &i, 1000, "shutdown", "test", "why", "delay")
            .unwrap();
        c.request(Operation::PowerOff, true, Instant::now())
            .unwrap();
        assert!(
            c.inhibit(Some(access), &i, 1000, "shutdown", "test", "late", "delay")
                .is_err()
        );
        assert!(
            c.request(Operation::PowerOff, true, Instant::now())
                .is_err()
        );
        c.tick(Instant::now()).unwrap();
        assert_eq!(f.executed.load(std::sync::atomic::Ordering::SeqCst), 0);
        c.control(Association(1), Control::CloseContext(context))
            .unwrap();
        drop((block, delay));
        settle(&mut c);
        assert_eq!(f.executed.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            c.events,
            vec![
                Event::ActionStarting(Operation::PowerOff),
                Event::ActionStopped(Operation::PowerOff)
            ]
        );
    }
    #[test]
    fn final_duplicate_close_deadline_and_rearm_after_failure() {
        let (mut c, _, _, _service, i) = setup(true);
        let access = i.requester;
        let fd = c
            .inhibit(
                Some(access),
                &i,
                1000,
                "sleep:shutdown",
                "test",
                "why",
                "delay",
            )
            .unwrap();
        let duplicate = fd.try_clone().unwrap();
        drop(fd);
        c.tick(Instant::now()).unwrap();
        assert_eq!(c.inhibitors.len(), 1);
        c.request(Operation::Suspend, false, Instant::now())
            .unwrap();
        c.tick(Instant::now() + Duration::from_secs(1)).unwrap();
        settle(&mut c);
        assert!(!c.snapshot().preparing_for_sleep);
        drop(duplicate);
        c.tick(Instant::now()).unwrap();
        assert!(c.inhibitors.is_empty());
        assert!(
            c.inhibit(Some(access), &i, 1000, "sleep", "test", "rearm", "delay")
                .is_ok()
        );
    }
    #[test]
    fn eof_cleans_accesses_not_admitted_effect() {
        let (mut c, f, _, _service, i) = setup(false);
        let access = i.requester;
        let _fd = c
            .inhibit(Some(access), &i, 1000, "sleep", "test", "why", "delay")
            .unwrap();
        c.request(Operation::Suspend, false, Instant::now())
            .unwrap();
        c.disconnect(Association(1));
        assert!(c.accesses.is_empty());
        assert!(c.inhibitors.is_empty());
        settle(&mut c);
        assert_eq!(f.executed.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
    #[test]
    fn reject_noncontract_categories_modes_and_labels() {
        let (mut c, _, _, _service, i) = setup(false);
        let a = i.requester;
        for what in [
            "idle",
            "handle-power-key",
            "shutdown:sleep",
            "sleep:sleep",
            "",
        ] {
            assert!(
                c.inhibit(Some(a), &i, 1000, what, "who", "why", "block")
                    .is_err()
            );
        }
        assert!(
            c.inhibit(Some(a), &i, 1000, "sleep", "who", "why", "weak")
                .is_err()
        );
        assert!(
            c.inhibit(Some(a), &i, 1000, "sleep", &"x".repeat(257), "why", "block")
                .is_err()
        );
    }
}
