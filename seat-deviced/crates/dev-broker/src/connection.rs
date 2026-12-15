//! One independently owned seatd transport. Output is a single ordered stream
//! produced by its caller; close notification cannot be blocked by data.
//! The caller drives this future on its server runtime; no executor is created.

use crate::seatd::{
    protocol::{MAX_BUFFER_LEN, Packet},
    transport::{Connection, ReadStatus},
};
use async_io::Async;
use futures_util::FutureExt;
use server_execution::{mpsc, oneshot, watch};
use std::collections::VecDeque;
use std::io;
use std::os::fd::AsRawFd;
use std::os::fd::OwnedFd;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub struct Request<K> {
    pub connection: K,
    pub packet: Packet,
    pub done: oneshot::Sender<()>,
}

pub enum Event<K> {
    Delivered { connection: K, tag: u64 },
}

pub struct Output {
    pub permission: Option<crate::permit::Permit>,
    pub bytes: Vec<u8>,
    pub fd: Option<OwnedFd>,
    pub tag: Option<u64>,
    pub quota: Option<server_execution::OwnedSemaphorePermit>,
}

#[derive(Clone)]
pub struct Close {
    changed: watch::Sender,
    alive: Arc<AtomicBool>,
}

impl Close {
    pub fn gate(&self) -> Arc<AtomicBool> {
        self.alive.clone()
    }
    pub fn signal(&self) {
        self.alive.store(false, Ordering::Release);
        self.changed.send_replace(true);
    }
    pub fn is_closed(&self) -> bool {
        !self.alive.load(Ordering::Acquire)
    }
}

pub struct Port {
    output: mpsc::Sender<Output>,
    pub close: Close,
}

impl Port {
    pub fn send(&self, output: Output) -> bool {
        if self.close.is_closed() {
            return false;
        }
        if self.output.try_send(output).is_err() {
            self.close.signal();
            return false;
        }
        true
    }
}

impl Drop for Port {
    fn drop(&mut self) {
        self.close.signal();
    }
}

pub fn channel() -> (Port, mpsc::Receiver<Output>, watch::Receiver) {
    let (output, receiver) = mpsc::channel(32);
    let (close, closed) = watch::channel(false);
    (
        Port {
            output,
            close: Close {
                changed: close,
                alive: Arc::new(AtomicBool::new(true)),
            },
        },
        receiver,
        closed,
    )
}

async fn closing(closed: &mut watch::Receiver) {
    while !*closed.borrow_and_update() {
        if closed.changed().await.is_err() {
            return;
        }
    }
}

async fn completed(pending: &mut Option<oneshot::Receiver<()>>) -> Result<(), oneshot::Canceled> {
    match pending {
        Some(pending) => pending.await,
        None => std::future::pending().await,
    }
}

pub async fn run<K: Copy + Send + 'static>(
    id: K,
    descriptor: OwnedFd,
    output: mpsc::Receiver<Output>,
    mut closed: watch::Receiver,
    requests: mpsc::Sender<Request<K>>,
    events: mpsc::Sender<Event<K>>,
) -> io::Result<()> {
    let mut connection = Connection::new(descriptor)?;
    let duplicate = connection.fd().try_clone_to_owned()?;
    let watched = Async::new(duplicate)?;
    let mut pending = None;
    let mut tags = VecDeque::new();
    let mut quotas = Vec::new();
    loop {
        if *closed.borrow() {
            return Ok(());
        }
        if !connection.wants_write() || connection.flush()? {
            quotas.clear();
            while let Some(tag) = tags.pop_front() {
                futures_util::select_biased! {
                    _ = closing(&mut closed).fuse() => return Ok(()),
                    sent = events.send(Event::Delivered { connection: id, tag }).fuse() => if sent.is_err() { return Ok(()) },
                }
            }
        }
        // Output queue order is also the order of protocol replies and enable/
        // disable notifications; OPENED can never be overtaken by ENABLE.
        if let Ok(next) = output.try_recv() {
            connection.queue_checked(next.bytes, next.fd, next.permission)?;
            if let Some(quota) = next.quota {
                quotas.push(quota);
            }
            if let Some(tag) = next.tag {
                tags.push_back(tag);
            }
            continue;
        }
        if pending.is_some()
            && connection.can_process_input()
            && let Some(packet) = connection.take_disable_ack()?
        {
            let (done, _completed) = oneshot::channel();
            futures_util::select_biased! {
                _ = closing(&mut closed).fuse() => return Ok(()),
                sent = requests.send(Request { connection: id, packet, done }).fuse() => if sent.is_err() { return Ok(()) },
            }
            continue;
        }
        if pending.is_none()
            && connection.can_process_input()
            && let Some(packet) = connection.next_packet()?
        {
            let (done, receiver) = oneshot::channel();
            futures_util::select_biased! {
                _ = closing(&mut closed).fuse() => return Ok(()),
                sent = requests.send(Request { connection: id, packet, done }).fuse() => if sent.is_err() { return Ok(()) },
            }
            pending = Some(receiver);
            continue;
        }
        if connection.is_eof() {
            return Ok(());
        }
        // Recheck directly after freeing decoder space. Readiness may have
        // been cleared while the buffer was full and kernel bytes remained.
        if connection.pending_input() < MAX_BUFFER_LEN {
            match connection.read()? {
                ReadStatus::Eof => return Ok(()),
                ReadStatus::Progress => {
                    if connection.received_fd_count() != 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected client descriptors",
                        ));
                    }
                    continue;
                }
                ReadStatus::WouldBlock => {}
            }
        }
        let wants_write = connection.wants_write();
        futures_util::select_biased! {
            _ = closing(&mut closed).fuse() => return Ok(()),
            result = completed(&mut pending).fuse() => {
                if result.is_err() { return Ok(()) }
                pending = None;
            }
            next = output.recv().fuse() => {
                let Some(next) = next else { return Ok(()) };
                connection.queue_checked(next.bytes, next.fd, next.permission)?;
                if let Some(quota) = next.quota { quotas.push(quota); }
                if let Some(tag) = next.tag { tags.push_back(tag); }
            }
            readiness = (async {
                if wants_write { futures_lite::future::or(watched.readable(), watched.writable()).await }
                else { watched.readable().await }
            }).fuse() => {
                readiness?;
                // POLLRDHUP detects final close even with a full decoder and a
                // policy waiter. It is not a completed-withdrawal receipt.
                let mut fd = libc::pollfd { fd: watched.get_ref().as_raw_fd(), events: libc::POLLIN | libc::POLLRDHUP, revents: 0 };
                if unsafe { libc::poll(&mut fd, 1, 0) } < 0 { return Err(io::Error::last_os_error()); }
                if fd.revents & (libc::POLLHUP | libc::POLLRDHUP | libc::POLLERR) != 0 { return Ok(()); }
                if connection.pending_input() < MAX_BUFFER_LEN {
                    if connection.read()? == ReadStatus::Eof { return Ok(()); }
                    if connection.received_fd_count() != 0 { return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected client descriptors")) }
                }
                if wants_write { connection.flush()?; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seatd::protocol as wire;
    use futures_lite::io::AsyncReadExt;
    use nix::sys::socket::{setsockopt, sockopt::SndBuf};
    use std::{io::Write, os::unix::net::UnixStream, time::Duration};

    #[server_execution::test]
    async fn initial_enable_tag_waits_until_the_whole_output_is_flushed() {
        let (server, client) = UnixStream::pair().unwrap();
        setsockopt(&server, SndBuf, &4096).unwrap();
        let mut client = Async::new(client).unwrap();
        let (port, output, closed) = channel();
        let (requests, _incoming) = mpsc::channel(8);
        let (events, deliveries) = mpsc::channel(8);
        let executor = async_executor::Executor::new();
        let transport = executor.spawn(run(1u64, server.into(), output, closed, requests, events));
        executor
            .run(async {
                // Force a short write of the tagged output on a local socket.
                // A real open/enable batch is much smaller than this fixture.
                let mut bytes = wire::empty(wire::SERVER_PONG).repeat(16_384);
                bytes.extend(wire::seat_opened("seat-test").unwrap());
                bytes.extend(wire::empty(wire::SERVER_ENABLE_SEAT));
                assert!(port.send(Output {
                    permission: None,
                    bytes: bytes.clone(),
                    fd: None,
                    tag: Some(7),
                    quota: None,
                }));
                server_execution::timeout(Duration::from_secs(2), async {
                    let mut observed = vec![0; bytes.len()];
                    client.read_exact(&mut observed[..1]).await.unwrap();
                    assert!(deliveries.try_recv().is_err());
                    client.read_exact(&mut observed[1..]).await.unwrap();
                    assert_eq!(observed, bytes);
                    assert!(matches!(
                        deliveries.recv().await,
                        Some(Event::Delivered {
                            connection: 1,
                            tag: 7
                        })
                    ));
                })
                .await
                .unwrap();
                port.close.signal();
                transport.await.unwrap();
            })
            .await;
    }

    #[server_execution::test]
    async fn disable_ack_overtakes_unadmitted_policy_wait_without_reordering_normal_requests() {
        let (server, mut client) = UnixStream::pair().unwrap();
        let (port, output, closed) = channel();
        let (requests, incoming) = mpsc::channel(8);
        let (events, _deliveries) = mpsc::channel(8);
        let executor = async_executor::Executor::new();
        let transport = executor.spawn(run(1u64, server.into(), output, closed, requests, events));
        executor
            .run(async {
                client
                    .write_all(&wire::packet(wire::CLIENT_OPEN_DEVICE, b"pending").unwrap())
                    .unwrap();
                let open = incoming.recv().await.unwrap();
                assert_eq!(open.packet.opcode, wire::CLIENT_OPEN_DEVICE);
                // Simulate a parent-owned admission read waiting behind a writer.
                client.write_all(&wire::empty(wire::CLIENT_PING)).unwrap();
                client
                    .write_all(&wire::empty(wire::CLIENT_DISABLE_SEAT))
                    .unwrap();
                let ack = server_execution::timeout(Duration::from_secs(1), incoming.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(ack.packet.opcode, wire::CLIENT_DISABLE_SEAT);
                let _ = ack.done.send(());
                assert!(
                    server_execution::timeout(Duration::from_millis(5), incoming.recv())
                        .await
                        .is_err()
                );
                open.done.send(()).unwrap();
                let ping = server_execution::timeout(Duration::from_secs(1), incoming.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(ping.packet.opcode, wire::CLIENT_PING);
                let _ = ping.done.send(());
                port.close.signal();
                transport.await.unwrap();
            })
            .await;
    }
}
