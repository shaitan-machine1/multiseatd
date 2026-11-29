// SPDX-License-Identifier: GPL-3.0-only
//! One explicit native libudev owner. No context-free-seat cache. A capacity-one
//! dirty notification coalesces events; every capture triggers a fresh filtered
//! scan, not replay of stale assignment properties or a manual refresh phase.
use crate::catalog::{NODE_LIMIT, Node};
use seat_udev::{PhysicalMonitor, SeatName};
use server_execution::oneshot;
use std::{
    collections::BTreeSet,
    io,
    os::{fd::AsRawFd, unix::net::UnixStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::JoinHandle,
};

enum Command {
    Scan(BTreeSet<String>, oneshot::Sender<io::Result<Vec<Node>>>),
    Stop,
}
#[derive(Clone)]
pub struct Discovery {
    native: Option<Arc<Native>>,
    healthy: Arc<AtomicBool>,
    #[cfg(any(test, feature = "test-support"))]
    fixture: Option<Arc<std::sync::Mutex<Vec<Node>>>>,
}
struct Native {
    commands: mpsc::SyncSender<Command>,
    wake: UnixStream,
}
impl Native {
    fn send(&self, command: Command) -> io::Result<()> {
        self.commands
            .try_send(command)
            .map_err(|_| io::Error::other("discovery queue unavailable"))?;
        let byte = 1u8;
        let written = unsafe {
            libc::send(
                self.wake.as_raw_fd(),
                (&byte as *const u8).cast(),
                1,
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            )
        };
        if written < 0 {
            let error = io::Error::last_os_error();
            // A full wake socket is already readable: the owner will drain
            // the queued commands. Other failures must not masquerade as delivery.
            if error.kind() != io::ErrorKind::WouldBlock {
                return Err(error);
            }
        } else if written != 1 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "udev command wake",
            ));
        }
        Ok(())
    }
}
struct Lifetime(Arc<AtomicBool>);
impl Drop for Lifetime {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
pub struct Owner {
    pub control: Discovery,
    pub changes: async_channel::Receiver<()>,
    thread: Option<JoinHandle<io::Result<()>>>,
    #[cfg(any(test, feature = "test-support"))]
    fixture_changes: Option<async_channel::Sender<()>>,
}
impl Owner {
    pub fn start() -> io::Result<Self> {
        let (wake, waiting) = UnixStream::pair()?;
        wake.set_nonblocking(true)?;
        waiting.set_nonblocking(true)?;
        let (tx, rx) = mpsc::sync_channel(8);
        let (changes, events) = async_channel::bounded(1);
        let (ready, started) = mpsc::sync_channel(1);
        let healthy = Arc::new(AtomicBool::new(true));
        let lifetime = Lifetime(healthy.clone());
        let thread = std::thread::Builder::new()
            .name("device-udev".into())
            .spawn(move || {
                // Fence queued/in-flight admissions even before the async
                // policy owner observes monitor exit or panic.
                let _lifetime = lifetime;
                let mut monitor = PhysicalMonitor::new().map_err(io::Error::other)?;
                ready
                    .send(())
                    .map_err(|_| io::Error::other("discovery startup abandoned"))?;
                loop {
                    if drain(&mut monitor)? {
                        let _ = changes.try_send(());
                    }
                    while let Ok(command) = rx.try_recv() {
                        match command {
                            Command::Stop => return Ok(()),
                            Command::Scan(seats, reply) => {
                                let _ = reply.send(snapshot(&mut monitor, &seats));
                            }
                        }
                    }
                    let mut fds = [
                        libc::pollfd {
                            fd: waiting.as_raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        },
                        libc::pollfd {
                            fd: monitor.fd().as_raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        },
                    ];
                    if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
                        let error = io::Error::last_os_error();
                        if error.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(error);
                    }
                    if fds.iter().any(|fd| {
                        fd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
                    }) {
                        return Err(io::Error::other("discovery descriptor failed"));
                    }
                    if fds[0].revents & libc::POLLIN != 0 {
                        let mut bytes = [0u8; 64];
                        unsafe {
                            libc::read(waiting.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len());
                        }
                    }
                }
            })?;
        started
            .recv()
            .map_err(|_| io::Error::other("udev monitor startup failed"))?;
        Ok(Self {
            control: Discovery {
                native: Some(Arc::new(Native { commands: tx, wake })),
                healthy,
                #[cfg(any(test, feature = "test-support"))]
                fixture: None,
            },
            changes: events,
            thread: Some(thread),
            #[cfg(any(test, feature = "test-support"))]
            fixture_changes: None,
        })
    }
    /// Explicit test-support entrypoint: only private regular-file fixtures.
    /// No monitor, udev enumeration, devnode opens or kernel-device operations.
    #[cfg(feature = "test-support")]
    pub fn fixture_directory(root: &std::path::Path) -> io::Result<Self> {
        seat_control::server::root_directory(root)?;
        Ok(Self::fixture(fixture_nodes(root)?))
    }
    #[cfg(any(test, feature = "test-support"))]
    fn fixture(nodes: Vec<Node>) -> Self {
        let (send, changes) = async_channel::bounded(1);
        Self {
            control: Discovery::fixture(Arc::new(std::sync::Mutex::new(nodes))),
            changes,
            thread: None,
            fixture_changes: Some(send),
        }
    }
    pub fn stop(&mut self) -> io::Result<()> {
        self.control.healthy.store(false, Ordering::Release);
        #[cfg(any(test, feature = "test-support"))]
        self.fixture_changes.take();
        if let Some(native) = &self.control.native {
            native.send(Command::Stop)?;
        }
        if self
            .thread
            .as_ref()
            .is_some_and(|thread| thread.is_finished())
        {
            self.thread
                .take()
                .unwrap()
                .join()
                .map_err(|_| io::Error::other("discovery panic"))??;
        }
        Ok(())
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
impl Discovery {
    pub(crate) fn lifetime(&self) -> Arc<AtomicBool> {
        self.healthy.clone()
    }
    pub(crate) fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire)
    }
    pub async fn scan(&self, seats: BTreeSet<String>) -> io::Result<Vec<Node>> {
        if !self.is_healthy() {
            return Err(io::Error::other("device discovery owner unavailable"));
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(fixture) = &self.fixture {
            return Ok(fixture
                .lock()
                .unwrap()
                .iter()
                .filter(|node| seats.contains(&node.seat))
                .cloned()
                .collect());
        }
        let (tx, rx) = oneshot::channel();
        self.native
            .as_ref()
            .ok_or_else(|| io::Error::other("missing discovery owner"))?
            .send(Command::Scan(seats, tx))?;
        rx.await
            .map_err(|_| io::Error::other("discovery owner exited"))?
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(nodes: Arc<std::sync::Mutex<Vec<Node>>>) -> Self {
        Self {
            native: None,
            healthy: Arc::new(AtomicBool::new(true)),
            fixture: Some(nodes),
        }
    }
}
#[cfg(any(test, feature = "test-support"))]
fn fixture_nodes(root: &std::path::Path) -> io::Result<Vec<Node>> {
    use std::{
        io::Read,
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };
    // Pin before inspecting: no driver I/O, symlink following or FIFO blocking.
    // Read through that pin, not a pathname that could be replaced after checking.
    let inventory = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(root.join("inventory"))?;
    let metadata = inventory.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(io::Error::other(
            "fixture inventory must be a single-link regular file",
        ));
    }
    let mut text = String::new();
    std::fs::File::open(format!("/proc/self/fd/{}", inventory.as_raw_fd()))?
        .take(65537)
        .read_to_string(&mut text)?;
    if text.len() > 65536 {
        return Err(io::Error::other("fixture inventory too large"));
    }
    let mut nodes = Vec::new();
    let mut names = BTreeSet::new();
    for line in text.lines() {
        let (seat, name) = line
            .split_once('\t')
            .ok_or_else(|| io::Error::other("fixture inventory expects seat TAB basename"))?;
        if name.is_empty() || name.contains(['/', '\t']) || matches!(name, "." | ".." | "inventory")
        {
            return Err(io::Error::other("invalid fixture basename"));
        }
        if !names.insert(name.to_owned()) {
            return Err(io::Error::other("duplicate fixture basename"));
        }
        nodes.push(Node::fixture_file(&root.join(name), seat, name)?);
        if nodes.len() > NODE_LIMIT {
            return Err(io::Error::other("too many fixture nodes"));
        }
    }
    Ok(nodes)
}

fn drain(monitor: &mut PhysicalMonitor) -> io::Result<bool> {
    let mut changed = false;
    for _ in 0..4096 {
        match monitor.receive().map_err(io::Error::other)? {
            Some(_) => changed = true,
            None => return Ok(changed),
        }
    }
    Err(io::Error::other(
        "udev input exceeds bounded capture; refusing stale admission",
    ))
}
fn snapshot(monitor: &mut PhysicalMonitor, seats: &BTreeSet<String>) -> io::Result<Vec<Node>> {
    let seats = seats
        .iter()
        .map(|name| SeatName::parse(name.clone()).map_err(io::Error::other))
        .collect::<io::Result<BTreeSet<_>>>()?;
    // Re-enumeration after raced events avoids publishing a pre-monitor view.
    // If hotplug never quiesces, fail closed rather than certify stale access.
    for _ in 0..8 {
        let mut nodes = Vec::new();
        let mut paths = BTreeSet::new();
        for resolved in seat_udev::enumerate_for_seats(&seats).map_err(io::Error::other)? {
            if let Some(node) = Node::observed(resolved)?
                && paths.insert(node.spec.path.clone())
            {
                nodes.push(node);
            }
        }
        if seats.contains(&SeatName::seat0()) {
            for path in seat_udev::static_direct_nodes().map_err(io::Error::other)? {
                if paths.insert(path.clone()) {
                    match Node::static_node(&path) {
                        Ok(node) => nodes.push(node),
                        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENODEV)) => {
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        if nodes.len() > NODE_LIMIT {
            return Err(io::Error::other("discovery node limit"));
        }
        if !drain(monitor)? {
            return Ok(nodes);
        }
    }
    Err(io::Error::other("udev enumeration did not stabilize"))
}

#[cfg(test)]
mod fixture_tests {
    use super::*;

    #[test]
    fn static_fixture_keeps_notifications_open_until_stop() {
        let mut owner = Owner::fixture(Vec::new());
        assert!(owner.control.is_healthy());
        assert_eq!(
            owner.changes.try_recv(),
            Err(async_channel::TryRecvError::Empty)
        );
        owner.stop().unwrap();
        assert!(!owner.control.is_healthy());
        assert_eq!(
            owner.changes.try_recv(),
            Err(async_channel::TryRecvError::Closed)
        );
    }

    #[test]
    fn broken_command_wake_is_not_successful_delivery() {
        let (wake, read) = UnixStream::pair().unwrap();
        let (commands, _incoming) = mpsc::sync_channel(1);
        let native = Native { commands, wake };
        drop(read);
        assert_eq!(
            native.send(Command::Stop).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn discovery_exit_fences_lifetime_on_return_and_panic() {
        for panic in [false, true] {
            let healthy = Arc::new(AtomicBool::new(true));
            let worker = healthy.clone();
            let thread = std::thread::spawn(move || {
                let _lifetime = Lifetime(worker);
                assert!(!panic, "injected disposable discovery worker panic");
            });
            assert_eq!(thread.join().is_err(), panic);
            assert!(!healthy.load(Ordering::Acquire));
        }
    }

    #[test]
    fn fixture_inventory_is_bounded_and_strict_without_native_discovery() {
        let root = tempfile::tempdir().unwrap();
        let inventory = root.path().join("inventory");
        std::fs::write(root.path().join("node"), b"disposable").unwrap();
        std::fs::write(&inventory, "seat-test\tnode\n").unwrap();
        let nodes = fixture_nodes(root.path()).unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].seat, "seat-test");
        assert!(nodes[0].broker.is_none());
        for bad in [
            "seat-test",
            "invalid\tnode",
            "seat-test\t../node",
            "seat-test\tinventory",
            "seat-test\tnode\textra",
            "seat-test\tnode\nseat-other\tnode",
        ] {
            std::fs::write(&inventory, bad).unwrap();
            assert!(fixture_nodes(root.path()).is_err(), "accepted {bad:?}");
        }
        std::fs::write(&inventory, "x".repeat(65537)).unwrap();
        assert!(fixture_nodes(root.path()).is_err());
        std::fs::write(&inventory, b"\xff").unwrap();
        assert!(fixture_nodes(root.path()).is_err());
        std::fs::write(&inventory, "").unwrap();
        assert!(fixture_nodes(root.path()).unwrap().is_empty());
    }

    #[test]
    fn fixture_inventory_rejects_links_and_special_files_without_opening_them() {
        let root = tempfile::tempdir().unwrap();
        let inventory = root.path().join("inventory");
        let source = root.path().join("source");
        std::fs::write(&source, "").unwrap();
        std::os::unix::fs::symlink(&source, &inventory).unwrap();
        assert!(fixture_nodes(root.path()).is_err());
        std::fs::remove_file(&inventory).unwrap();
        std::fs::hard_link(&source, &inventory).unwrap();
        assert!(fixture_nodes(root.path()).is_err());
        std::fs::remove_file(&inventory).unwrap();
        std::fs::create_dir(&inventory).unwrap();
        assert!(fixture_nodes(root.path()).is_err());
        std::fs::remove_dir(&inventory).unwrap();
        let path = std::ffi::CString::new(inventory.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        assert!(fixture_nodes(root.path()).is_err());
    }
}
