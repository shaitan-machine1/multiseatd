//! Explicit server-side asynchronous transport integration. Never used to create
//! a runtime in a synchronous SDK. Application resources are not inventoried here.
use crate::{Frame, Operation, Status, transport::Framed};
use async_io::{Async, Timer};
use async_lock::Mutex;
use futures_lite::future;
use std::{
    collections::BTreeSet,
    future::Future,
    io,
    os::{
        fd::{AsFd, OwnedFd},
        unix::{
            fs::{MetadataExt, OpenOptionsExt},
            net::UnixStream,
        },
    },
    path::{Component, Path, PathBuf},
    time::Instant,
};
use uuid::Uuid;

pub async fn deadline<T>(at: Instant, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    if at <= Instant::now() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "control deadline expired before admission",
        ));
    }
    future::or(work, async move {
        Timer::at(at).await;
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "control deadline expired",
        ))
    })
    .await
}

pub struct Socket {
    framed: Framed,
    ready: Async<OwnedFd>,
}
impl Socket {
    pub fn new(stream: UnixStream) -> io::Result<Self> {
        let framed = Framed::new(stream)?;
        let ready = Async::new(framed.as_fd().try_clone_to_owned()?)?;
        Ok(Self { framed, ready })
    }
    pub fn idle_connection_lost(&self) -> io::Result<bool> {
        use std::os::fd::AsRawFd;
        let mut byte = 0u8;
        let result = unsafe {
            libc::recv(
                self.ready.get_ref().as_raw_fd(),
                (&mut byte as *mut u8).cast(),
                1,
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        if result >= 0 {
            // EOF or unsolicited data while no request is outstanding both retire
            // the association; no background callback/message protocol exists.
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted => Ok(false),
            io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected => Ok(true),
            _ => Err(error),
        }
    }
    pub async fn send(&mut self, frame: Frame) -> io::Result<()> {
        self.framed.queue(frame)?;
        while !self.framed.flush()? {
            self.ready.writable().await?;
        }
        Ok(())
    }
    pub async fn receive(&mut self) -> io::Result<Frame> {
        loop {
            if let Some(frame) = self.framed.receive()? {
                return Ok(frame);
            }
            self.ready.readable().await?;
        }
    }
    pub async fn exchange(&mut self, request: Frame) -> io::Result<Frame> {
        let id = request.request_id;
        let opcode = request.opcode;
        self.send(request).await?;
        let reply = self.receive().await?;
        if !reply.reply || reply.request_id != id || reply.opcode != opcode {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "uncorrelated control reply",
            ));
        }
        Ok(reply)
    }
}
struct Association {
    socket: Socket,
    contexts: BTreeSet<Uuid>,
    next: u64,
}
impl Association {
    async fn call(&mut self, operation: &Operation) -> io::Result<Frame> {
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| io::Error::other("request ID exhausted"))?;
        self.socket.exchange(Frame::request(id, operation)?).await
    }
}
#[derive(Default)]
struct Link {
    association: Option<Association>,
    // Lost associations are not withdrawal receipts. The manager retains
    // these contexts (bounded by MAX_CONTEXTS) rather than claiming closure.
    unconfirmed: BTreeSet<Uuid>,
}
impl Link {
    fn lose(&mut self) {
        if let Some(association) = self.association.take() {
            self.unconfirmed.extend(association.contexts);
        }
    }
    fn check(&self, context: Uuid) -> io::Result<()> {
        if self.unconfirmed.contains(&context) {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "provider cleanup is unconfirmed after control loss",
            ));
        }
        Ok(())
    }
}
struct Session<'a> {
    link: &'a mut Link,
    armed: bool,
}
impl Drop for Session<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.link.lose();
        }
    }
}
/// One root-authenticated configured service association, shared across seats.
/// Serialization is transport-local, not a global context policy lock. Any
/// cancellation after transport admission discards the association, never leaving
/// an unmatched reply for the next caller. No business operation is auto-retried.
pub struct Client {
    path: PathBuf,
    link: Mutex<Link>,
}
impl Client {
    pub fn from_manifest(directory: &Path, service: &str) -> io::Result<Self> {
        if service.is_empty()
            || service.len() > 63
            || !service
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid service manifest name",
            ));
        }
        root_directory(directory)?;
        let path = directory.join(service);
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.uid() != 0 || metadata.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unsafe service manifest",
            ));
        }
        use std::io::Read;
        let mut bytes = Vec::new();
        (&mut file).take(4097).read_to_end(&mut bytes)?;
        if bytes.len() > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest exceeds bound",
            ));
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "manifest is not UTF-8"))?;
        let endpoint = text.strip_suffix('\n').unwrap_or(text);
        if endpoint.is_empty()
            || endpoint.chars().any(char::is_control)
            || !Path::new(endpoint).is_absolute()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest must contain one absolute socket path",
            ));
        }
        Ok(Self {
            path: PathBuf::from(endpoint),
            link: Mutex::default(),
        })
    }
    /// Check that the manifest endpoint is listening. This does not introduce a
    /// context or guarantee that the provider has started processing requests.
    pub async fn probe_listener(&self) -> io::Result<()> {
        let parent = self
            .path
            .parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "endpoint has no parent"))?;
        root_directory(parent)?;
        let stream = Async::<UnixStream>::connect(&self.path).await?;
        crate::transport::root_peer(stream.get_ref().as_fd())?;
        Ok(())
    }

    /// Nonblocking observation for the daemon's own control-loss source. Never
    /// reads another in-flight request's reply or waits behind its transport lock.
    pub fn observe_disconnect(&self) -> io::Result<bool> {
        let Some(mut guard) = self.link.try_lock() else {
            return Ok(false);
        };
        let Some(association) = guard.association.as_ref() else {
            return Ok(false);
        };
        match association.socket.idle_connection_lost() {
            Ok(false) => Ok(false),
            result => {
                guard.lose();
                result
            }
        }
    }
    pub async fn open_service(
        &self,
        operation: Operation,
        seat: &str,
        enabled: bool,
        at: Instant,
    ) -> io::Result<Frame> {
        if !matches!(operation, Operation::OpenService { .. }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected open_service",
            ));
        }
        // Expired unadmitted lock waits never introduce contexts or run work later.
        let context = operation.context();
        let mut guard = deadline(at, async { Ok(self.link.lock().await) }).await?;
        guard.check(context)?;
        let mut session = Session {
            link: &mut guard,
            armed: true,
        };
        let result = deadline(at, async {
            if session.link.association.is_none() {
                let parent = self.path.parent().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "endpoint has no parent")
                })?;
                root_directory(parent)?;
                // Local Unix connect performs no peer application work. Authenticate
                // after connect; protected parents prevent unprivileged substitution.
                let stream = UnixStream::connect(&self.path)?;
                session.link.association = Some(Association {
                    socket: Socket::new(stream)?,
                    contexts: BTreeSet::new(),
                    next: 1,
                });
            }
            let association = session
                .link
                .association
                .as_mut()
                .expect("association initialized");
            if !association.contexts.contains(&context) {
                if association.contexts.len() >= crate::MAX_CONTEXTS {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "shadow context limit",
                    ));
                }
                // Record the possible introduction before sending it. An
                // uncertain result must never become a successful no-op close.
                association.contexts.insert(context);
                let opened = association
                    .call(&Operation::OpenContext {
                        context,
                        seat: seat.into(),
                        enabled,
                    })
                    .await?;
                if opened.status != Status::Success {
                    if matches!(
                        opened.status,
                        Status::WithdrawalFailed | Status::CriticalFailure
                    ) {
                        return Err(effect_error("context introduction", &opened));
                    }
                    association.contexts.remove(&context);
                    return Ok(opened);
                }
            }
            let reply = association.call(&operation).await?;
            if matches!(
                reply.status,
                Status::WithdrawalFailed | Status::CriticalFailure
            ) {
                return Err(effect_error("service open", &reply));
            }
            Ok(reply)
        })
        .await;
        // Only a correlated, fully decoded result leaves this association usable.
        if result.is_ok() {
            session.armed = false;
        }
        result
    }
    /// State changes apply only to already-introduced contexts. Never connect to
    /// an absent service just because a context changes policy.
    pub async fn update_if_attached(&self, operation: Operation, at: Instant) -> io::Result<()> {
        self.transition(operation, at).await
    }
    /// Cleanup must not lazily reconnect or introduce a context just to close it.
    pub async fn close_if_attached(&self, context: Uuid, at: Instant) -> io::Result<()> {
        self.transition(Operation::CloseContext(context), at).await
    }
    async fn transition(&self, operation: Operation, at: Instant) -> io::Result<()> {
        let context = operation.context();
        let mut guard = deadline(at, async { Ok(self.link.lock().await) }).await?;
        guard.check(context)?;
        if !guard
            .association
            .as_ref()
            .is_some_and(|a| a.contexts.contains(&context))
        {
            return Ok(());
        }
        let mut session = Session {
            link: &mut guard,
            armed: true,
        };
        let association = session.link.association.as_mut().unwrap();
        let reply = deadline(at, association.call(&operation)).await?;
        if reply.status != Status::Success {
            session.armed = !matches!(reply.status, Status::Busy | Status::NotReady);
            return Err(effect_error("context transition", &reply));
        }
        if matches!(operation, Operation::CloseContext(_)) {
            association.contexts.remove(&context);
        }
        session.armed = false;
        Ok(())
    }
}
fn effect_error(action: &str, reply: &Frame) -> io::Error {
    io::Error::other(format!(
        "{action} failed: {:?}: {}",
        reply.status,
        String::from_utf8_lossy(&reply.payload)
    ))
}
/// Reject symlinked, relative, group/world-writable or non-root directory chains.
/// Seat names never enter this path. No root-trusted symlink policy is implicit.
pub fn root_directory(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected absolute trusted directory",
        ));
    }
    let mut current = PathBuf::from("/");
    for component in path.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(name) => {
                current.push(name);
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "noncanonical trusted directory",
                ));
            }
        }
        let metadata = std::fs::symlink_metadata(&current)?;
        if !metadata.is_dir() || metadata.uid() != 0 || metadata.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unsafe root directory chain",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expired_work_does_not_run() {
        let ran = std::cell::Cell::new(false);
        let result = future::block_on(deadline(Instant::now(), async {
            ran.set(true);
            Ok(())
        }));
        assert!(result.is_err());
        assert!(!ran.get());
    }
    #[test]
    fn lost_association_must_not_turn_close_into_a_successful_noop() {
        let context = Uuid::now_v7();
        let link = Link {
            association: None,
            unconfirmed: BTreeSet::from([context]),
        };
        let client = Client {
            path: "/nonexistent/control".into(),
            link: Mutex::new(link),
        };
        future::block_on(async {
            let at = Instant::now() + std::time::Duration::from_secs(1);
            assert!(client.close_if_attached(Uuid::now_v7(), at).await.is_ok());
            let error = client.close_if_attached(context, at).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
            assert!(
                client
                    .update_if_attached(Operation::DisableContext(context), at)
                    .await
                    .is_err()
            );
        });
    }
    #[test]
    fn unsafe_directory_chains_are_rejected() {
        assert!(root_directory(Path::new("relative")).is_err());
        assert!(root_directory(Path::new("/tmp")).is_err());
        assert!(root_directory(Path::new("/../etc")).is_err());
    }
}
