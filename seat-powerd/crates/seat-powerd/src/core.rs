// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    identity::Identity,
    linux::{Effects, Outcome},
};
use seat_control::{
    Operation as Control, Status,
    lifecycle::{Association, Contexts, Lease},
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
}
enum Owner {
    Access(Uuid),
    Root,
}
struct Inhibitor {
    owner: Owner,
    observer: UnixStream,
    what: u8,
    delay: bool,
    who: String,
    why: String,
    uid: u32,
    pid: u32,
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
    accesses: BTreeMap<Uuid, Access>,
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
    ) -> std::result::Result<Vec<u8>, Status> {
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
                Ok(vec![])
            }
            Control::OpenAccess {
                context,
                requester,
                payload,
            } => {
                if !payload.is_empty() {
                    return Err(Status::InvalidArgument);
                }
                let lease = self.contexts.get(association, context)?;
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
                let id = Uuid::now_v7();
                self.accesses.insert(
                    id,
                    Access {
                        context,
                        lease,
                        identity,
                    },
                );
                Ok(id.as_bytes().to_vec())
            }
            Control::CloseAccess { context, access } => {
                self.contexts.get(association, context)?;
                if let Some(a) = self.accesses.get(&access) {
                    if a.context != context {
                        return Err(Status::NotAuthorized);
                    }
                    self.remove_access(access);
                }
                // Unknown IDs are bounded already-closed success, never translated.
                Ok(vec![])
            }
            Control::EnableContext(_) => {
                self.contexts.commit_enable(association, context)?;
                Ok(vec![])
            }
            Control::DisableContext(_) => {
                self.contexts.begin_disable(association, context)?;
                Ok(vec![])
            }
            Control::CloseContext(_) => {
                if self.closed.contains(&(association, context)) {
                    return Ok(vec![]);
                }
                self.contexts.begin_close(association, context)?;
                self.cleanup_context(context);
                self.contexts.commit_close(association, context)?;
                if self.closed.len() >= 4096 {
                    return Err(Status::LimitExceeded);
                }
                self.closed.insert((association, context));
                Ok(vec![])
            }
            Control::OpenConnection { .. } => Err(Status::Unsupported),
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
    fn remove_access(&mut self, id: Uuid) {
        self.accesses.remove(&id);
        let before = self.inhibitors.len();
        self.inhibitors
            .retain(|_, i| !matches!(i.owner,Owner::Access(a)if a==id));
        self.changed |= before != self.inhibitors.len();
    }
    pub fn authorize(&self, id: Uuid, sender: &Identity) -> Result<String> {
        let access = self
            .accesses
            .get(&id)
            .ok_or_else(|| err("NotAuthorized", "unknown/dead access"))?;
        if !access.lease.is_alive() || !access.identity.matches(sender)? {
            return Err(err(
                "NotAuthorized",
                "bus sender does not match access requester",
            ));
        }
        Ok(access.lease.seat.clone())
    }
    pub fn capability(&self, operation: Operation) -> Result<&'static str> {
        if !self.effects.supported(operation)? {
            return Ok("na");
        }
        if self
            .inhibitors
            .values()
            .any(|i| !i.delay && i.what & operation.category() != 0)
        {
            Ok("no")
        } else {
            Ok("yes")
        }
    }
    pub fn request(
        &mut self,
        operation: Operation,
        override_blocks: bool,
        now: Instant,
    ) -> Result<()> {
        self.reap()?;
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
        self.events.push(if operation == Operation::Suspend {
            Event::PrepareForSleep(true)
        } else {
            Event::PrepareForShutdown(true)
        });
        self.changed = true;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn inhibit(
        &mut self,
        access: Option<Uuid>,
        identity: &Identity,
        uid: u32,
        what: &str,
        who: &str,
        why: &str,
        mode: &str,
    ) -> Result<OwnedFd> {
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
            self.authorize(id, identity)?;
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
                uid,
                pid: identity.requester.pid,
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
                    i.uid,
                    i.pid,
                )
            })
            .collect()
    }
    fn reap(&mut self) -> Result<()> {
        let dead: Vec<_> = self
            .accesses
            .iter()
            .filter(|(_, a)| !a.lease.is_alive() || !a.identity.alive().unwrap_or(false))
            .map(|(id, _)| *id)
            .collect();
        for id in dead {
            self.remove_access(id);
        }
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
                        self.events.push(if t.operation == Operation::Suspend {
                            Event::PrepareForSleep(false)
                        } else {
                            Event::PrepareForShutdown(false)
                        });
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
    pub fn path_id(path: &str) -> Result<Uuid> {
        let text = path
            .strip_prefix("/org/SGLogin/SeatPowerd/access/a")
            .filter(|s| {
                s.len() == 32
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(|| err("NotAuthorized", "invalid access path"))?;
        let id = Uuid::parse_str(text).map_err(|e| err("InvalidArgument", e))?;
        seat_control::validate_id(id)?;
        Ok(id)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use seat_control::Requester;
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
    fn setup(fail: bool) -> (Core, Arc<Fake>, Uuid, Uuid, Identity) {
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
        let bytes = c
            .control(
                Association(1),
                Control::OpenAccess {
                    context,
                    requester: i.requester,
                    payload: vec![],
                },
            )
            .unwrap();
        let access = Uuid::from_slice(&bytes).unwrap();
        (c, f, context, access, i)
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
    fn disabled_context_authorized_wrong_close_denied() {
        let (mut c, _, context, access, i) = setup(false);
        assert_eq!(c.authorize(access, &i).unwrap(), "seat-empty");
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
        assert_eq!(
            c.control(
                Association(1),
                Control::CloseAccess {
                    context: other,
                    access
                }
            ),
            Err(Status::NotAuthorized)
        );
        c.control(Association(1), Control::CloseContext(context))
            .unwrap();
        assert!(c.authorize(access, &i).is_err());
        assert_eq!(
            c.control(
                Association(1),
                Control::OpenContext {
                    context,
                    seat: "seat-empty".into(),
                    enabled: false
                }
            ),
            Err(Status::Stopping)
        );
    }
    #[test]
    fn block_root_override_delay_and_survival() {
        let (mut c, f, context, access, i) = setup(false);
        let block = c
            .inhibit(Some(access), &i, 1000, "sleep", "test", "why", "block")
            .unwrap();
        assert_eq!(c.capability(Operation::Suspend).unwrap(), "no");
        assert!(
            c.request(Operation::Suspend, false, Instant::now())
                .is_err()
        );
        assert!(c.events.is_empty());
        let delay = c
            .inhibit(Some(access), &i, 1000, "sleep", "test", "why", "delay")
            .unwrap();
        c.request(Operation::Suspend, true, Instant::now()).unwrap();
        assert!(
            c.inhibit(Some(access), &i, 1000, "sleep", "test", "late", "delay")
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
            vec![Event::PrepareForSleep(true), Event::PrepareForSleep(false)]
        );
    }
    #[test]
    fn final_duplicate_close_deadline_and_rearm_after_failure() {
        let (mut c, _, _, access, i) = setup(true);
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
        let (mut c, f, _, access, i) = setup(false);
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
        let (mut c, _, _, a, i) = setup(false);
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
