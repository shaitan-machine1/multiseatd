// SPDX-License-Identifier: GPL-3.0-only
//! All-seat device/ACL owner. Policy sequencing never services the seatd transport;
//! its ACK/EOF and kernel-effect drivers run independently on this server executor.
pub mod catalog;
pub mod discovery;
pub mod state;
use seat_control::{lifecycle::Association, server::Socket};
use std::{
    io,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Release);
}
struct Fence {
    alive: Arc<AtomicBool>,
    association: Association,
    events: async_channel::Sender<state::Event>,
}
impl Drop for Fence {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        // Capacity is reserved by one active control association and bounded
        // request admission. EOF always fences permissions immediately.
        let _ = self
            .events
            .try_send(state::Event::Disconnect(self.association));
    }
}
async fn association(
    stream: std::os::unix::net::UnixStream,
    id: Association,
    events: async_channel::Sender<state::Event>,
) -> io::Result<()> {
    let mut socket = Socket::new(stream)?;
    let alive = Arc::new(AtomicBool::new(true));
    let _fence = Fence {
        alive: alive.clone(),
        association: id,
        events: events.clone(),
    };
    let mut last = 0;
    loop {
        let frame = socket.receive().await?;
        if frame.reply || frame.request_id <= last {
            return Err(io::Error::other("invalid control request ordering"));
        }
        last = frame.request_id;
        let operation = frame.operation()?;
        let (tx, rx) = server_execution::oneshot::channel();
        events
            .send(state::Event::Request {
                association: id,
                alive: alive.clone(),
                operation,
                reply: tx,
            })
            .await
            .map_err(io::Error::other)?;
        // Continue observing control EOF while policy is waiting for withdrawal.
        let wait = async { rx.await.map_err(io::Error::other) };
        let lost = async {
            loop {
                async_io::Timer::after(std::time::Duration::from_millis(5)).await;
                if socket.idle_connection_lost()? {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "control loss during effect",
                    ));
                }
            }
        };
        let result = futures_lite::future::or(wait, lost).await?;
        let (status, payload, fd) = match result {
            Ok(out) => (seat_control::Status::Success, out.payload, out.fd),
            Err(error) => (error.status, error.detail.into_bytes(), None),
        };
        socket.send(frame.response(status, payload, fd)?).await?;
    }
}
/// Native server startup. The source fixture tests instantiate State directly;
/// this entrypoint is never run on host devices by automated validation.
pub fn run(path: &Path) -> io::Result<()> {
    if unsafe { libc::geteuid() } != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "root required",
        ));
    }
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("control parent missing"))?;
    if parent == Path::new("/run/seat-deviced") && !parent.exists() {
        std::fs::create_dir(parent)?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
    }
    seat_control::server::root_directory(parent)?;
    let listener = UnixListener::bind(path)?;
    struct Remove<'a>(&'a Path);
    impl Drop for Remove<'_> {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0);
        }
    }
    let _remove = Remove(path);
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = stop as *const () as usize;
        libc::sigemptyset(&mut action.sa_mask);
        libc::sigaction(libc::SIGINT, &action, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &action, std::ptr::null_mut());
    }
    let effects = Arc::new(server_execution::Effects::new(4)?);
    let mut discovery = discovery::Owner::start()?;
    let executor = Arc::new(async_executor::Executor::new());
    let (events, incoming) = async_channel::bounded(256);
    let mut state = state::State::new(
        discovery.control.clone(),
        effects,
        executor.clone(),
        events.clone(),
    );
    let listener = async_io::Async::new(listener)?;
    let source = executor.spawn({
        let events = events.clone();
        let changes = discovery.changes.clone();
        async move {
            while changes.recv().await.is_ok() {
                if events.send(state::Event::Dirty).await.is_err() {
                    break;
                }
            }
        }
    });
    let controls = executor.spawn({
        let events = events.clone();
        async move {
            let mut next = 1u64;
            // One context-daemon association; cleanup is queued before the next
            // introduction. A disconnected association never revives resources.
            loop {
                let (stream, _) = listener.accept().await?;
                let id = Association(next);
                next = next
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("association IDs exhausted"))?;
                if let Err(error) = association(stream.into_inner()?, id, events.clone()).await {
                    tracing::warn!(%error,"control association ended");
                }
                events
                    .send(state::Event::Disconnect(id))
                    .await
                    .map_err(io::Error::other)?;
            }
            #[allow(unreachable_code)]
            Ok::<(), io::Error>(())
        }
    });
    let shutdown = executor.spawn({
        let events = events.clone();
        async move {
            while !STOP.load(Ordering::Acquire) {
                async_io::Timer::after(std::time::Duration::from_millis(20)).await;
            }
            let _ = events.send(state::Event::Stop).await;
        }
    });
    let result = futures_lite::future::block_on(executor.run(state.run(incoming)));
    futures_lite::future::block_on(async {
        controls.cancel().await;
        source.cancel().await;
        shutdown.cancel().await;
    });
    discovery.stop()?;
    result
}
