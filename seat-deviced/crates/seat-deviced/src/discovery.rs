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
    sync::{Arc, mpsc},
    thread::JoinHandle,
};

enum Command {
    Scan(BTreeSet<String>, oneshot::Sender<io::Result<Vec<Node>>>),
    Stop,
}
#[derive(Clone)]
pub struct Discovery {
    native: Option<Arc<Native>>,
    #[cfg(test)]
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
        unsafe {
            libc::send(
                self.wake.as_raw_fd(),
                (&byte as *const u8).cast(),
                1,
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            );
        }
        Ok(())
    }
}
pub struct Owner {
    pub control: Discovery,
    pub changes: async_channel::Receiver<()>,
    thread: Option<JoinHandle<io::Result<()>>>,
}
impl Owner {
    pub fn start() -> io::Result<Self> {
        let (wake, waiting) = UnixStream::pair()?;
        wake.set_nonblocking(true)?;
        waiting.set_nonblocking(true)?;
        let (tx, rx) = mpsc::sync_channel(8);
        let (changes, events) = async_channel::bounded(1);
        let (ready, started) = mpsc::sync_channel(1);
        let thread = std::thread::Builder::new()
            .name("device-udev".into())
            .spawn(move || {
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
                #[cfg(test)]
                fixture: None,
            },
            changes: events,
            thread: Some(thread),
        })
    }
    pub fn stop(&mut self) -> io::Result<()> {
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
    pub async fn scan(&self, seats: BTreeSet<String>) -> io::Result<Vec<Node>> {
        #[cfg(test)]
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
    #[cfg(test)]
    pub fn fixture(nodes: Arc<std::sync::Mutex<Vec<Node>>>) -> Self {
        Self {
            native: None,
            fixture: Some(nodes),
        }
    }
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
