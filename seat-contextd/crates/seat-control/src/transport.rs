//! Nonblocking Unix-stream transport. The server/caller owns polling and deadlines.
//! SCM_RIGHTS is attached exactly once to the first byte of its frame; all received
//! descriptors become owned immediately, including on malformed/truncated input.
use crate::{Frame, HEADER_LEN, Header};
use nix::sys::socket::{ControlMessage, MsgFlags, sendmsg};
use std::io::{self, IoSlice};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;

pub fn root_peer(socket: BorrowedFd<'_>) -> io::Result<libc::ucred> {
    let mut peer = libc::ucred {
        pid: 0,
        uid: u32::MAX,
        gid: u32::MAX,
    };
    let mut length = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: exact writable credential structure and a live borrowed socket.
    if unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut peer as *mut libc::ucred).cast(),
            &mut length,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    if length as usize != size_of::<libc::ucred>() || peer.uid != 0 || peer.pid <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "control peer is not authenticated root",
        ));
    }
    Ok(peer)
}

struct Output {
    frame: Frame,
    bytes: Vec<u8>,
    offset: usize,
}
pub struct Framed {
    stream: UnixStream,
    header: [u8; HEADER_LEN],
    header_used: usize,
    decoded: Option<Header>,
    body: Vec<u8>,
    body_used: usize,
    descriptor: Option<OwnedFd>,
    output: Option<Output>,
    failed: bool,
}
impl AsFd for Framed {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}
impl Framed {
    pub fn new(stream: UnixStream) -> io::Result<Self> {
        root_peer(stream.as_fd())?;
        Self::initialize(stream)
    }
    fn initialize(stream: UnixStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            header: [0; HEADER_LEN],
            header_used: 0,
            decoded: None,
            body: vec![],
            body_used: 0,
            descriptor: None,
            output: None,
            failed: false,
        })
    }
    pub fn wants_write(&self) -> bool {
        self.output.is_some()
    }
    pub fn queue(&mut self, frame: Frame) -> io::Result<()> {
        self.live()?;
        if self.output.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "control output occupied",
            ));
        }
        let mut bytes = frame.header()?.to_vec();
        bytes.extend_from_slice(&frame.payload);
        self.output = Some(Output {
            frame,
            bytes,
            offset: 0,
        });
        Ok(())
    }
    /// True only after the complete frame has entered the transport. This is
    /// publication, not proof the peer applied any operation.
    pub fn flush(&mut self) -> io::Result<bool> {
        self.live()?;
        let result = self.flush_inner();
        if result.is_err() {
            self.fence();
        }
        result
    }
    fn flush_inner(&mut self) -> io::Result<bool> {
        let Some(output) = self.output.as_mut() else {
            return Ok(true);
        };
        loop {
            let descriptor = output.frame.descriptor.as_ref().map(AsRawFd::as_raw_fd);
            let rights = descriptor.into_iter().collect::<Vec<_>>();
            let control = if output.offset == 0 && !rights.is_empty() {
                vec![ControlMessage::ScmRights(&rights)]
            } else {
                vec![]
            };
            match sendmsg::<()>(
                self.stream.as_raw_fd(),
                &[IoSlice::new(&output.bytes[output.offset..])],
                &control,
                MsgFlags::MSG_DONTWAIT | MsgFlags::MSG_NOSIGNAL,
                None,
            ) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "zero control write",
                    ));
                }
                Ok(count) => {
                    output.offset += count;
                    // SCM_RIGHTS was transferred with the first successful byte.
                    // No temporary endpoint copy may mask the client's final close.
                    output.frame.descriptor.take();
                    if output.offset == output.bytes.len() {
                        self.output.take();
                        return Ok(true);
                    }
                }
                Err(nix::errno::Errno::EINTR) => continue,
                Err(nix::errno::Errno::EAGAIN) => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        }
    }
    /// Returns one complete frame or WouldBlock as None. EOF is an error even
    /// between frames: the association owner must close all shadow resources.
    pub fn receive(&mut self) -> io::Result<Option<Frame>> {
        self.live()?;
        let result = self.receive_inner();
        if result.is_err() {
            self.fence();
        }
        result
    }
    fn receive_inner(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if self.decoded.is_none() && self.header_used == HEADER_LEN {
                let header = Header::decode(&self.header)?;
                if header.descriptors != usize::from(self.descriptor.is_some()) {
                    return Err(invalid("control descriptor count mismatch"));
                }
                self.body.resize(header.payload_len, 0);
                self.decoded = Some(header);
            }
            if let Some(header) = self.decoded
                && self.body_used == header.payload_len
            {
                let frame = Frame {
                    request_id: header.request_id,
                    opcode: header.opcode,
                    reply: header.reply,
                    status: header.status,
                    payload: std::mem::take(&mut self.body),
                    descriptor: self.descriptor.take(),
                };
                self.header_used = 0;
                self.body_used = 0;
                self.decoded = None;
                return Ok(Some(frame));
            }
            let first_byte = self.header_used == 0;
            let target = if self.decoded.is_none() {
                &mut self.header[self.header_used..]
            } else {
                &mut self.body[self.body_used..]
            };
            let (count, mut descriptors) = match receive_owned(self.stream.as_fd(), target) {
                Ok(received) => received,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(error) => return Err(error),
            };
            if descriptors.len() > 1
                || (!descriptors.is_empty() && (!first_byte || self.descriptor.is_some()))
            {
                return Err(invalid("unexpected or truncated control ancillary data"));
            }
            if let Some(descriptor) = descriptors.pop() {
                self.descriptor = Some(descriptor);
            }
            if count == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "control association closed",
                ));
            }
            if self.decoded.is_none() {
                self.header_used += count;
            } else {
                self.body_used += count;
            }
        }
    }
    fn live(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "control association fenced",
            ))
        } else {
            Ok(())
        }
    }
    fn fence(&mut self) {
        self.failed = true;
        self.output.take();
        self.descriptor.take();
        self.body.clear();
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }
}
// Extracted from dev-broker's retained-descriptor transport. Unlike nix cmsgs(),
// this owns installed rights even with MSG_CTRUNC before rejecting the message.
fn receive_owned(fd: BorrowedFd<'_>, bytes: &mut [u8]) -> io::Result<(usize, Vec<OwnedFd>)> {
    let mut control =
        [0usize; (size_of::<libc::cmsghdr>() + 16 * size_of::<i32>()).div_ceil(size_of::<usize>())];
    let mut iov = libc::iovec {
        iov_base: bytes.as_mut_ptr().cast(),
        iov_len: bytes.len(),
    };
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = &mut iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = size_of_val(&control);
    let count = unsafe {
        libc::recvmsg(
            fd.as_raw_fd(),
            &mut message,
            libc::MSG_DONTWAIT | libc::MSG_CMSG_CLOEXEC,
        )
    };
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut received = Vec::new();
    let mut unexpected = false;
    // SAFETY: kernel-written headers are additionally bounded to the control buffer.
    unsafe {
        let end = message.msg_control as usize + message.msg_controllen;
        let mut header = libc::CMSG_FIRSTHDR(&message);
        while !header.is_null() {
            let start = header as usize;
            if start + size_of::<libc::cmsghdr>() > end {
                unexpected = true;
                break;
            }
            let length = (*header).cmsg_len;
            let minimum = libc::CMSG_LEN(0) as usize;
            if length < minimum || length > end - start {
                unexpected = true;
                break;
            }
            if (*header).cmsg_level == libc::SOL_SOCKET && (*header).cmsg_type == libc::SCM_RIGHTS {
                let data = libc::CMSG_DATA(header).cast::<i32>();
                for index in 0..(length - minimum) / size_of::<i32>() {
                    received.push(OwnedFd::from_raw_fd(data.add(index).read_unaligned()));
                }
            } else {
                unexpected = true;
            }
            header = libc::CMSG_NXTHDR(&message, header);
        }
    }
    if unexpected || message.msg_flags & (libc::MSG_CTRUNC | libc::MSG_TRUNC) != 0 {
        return Err(invalid("unexpected or truncated control ancillary data"));
    }
    Ok((count as usize, received))
}
fn invalid(text: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Opcode, Operation, Status};
    use std::io::Write;
    use uuid::Uuid;
    fn pair() -> (Framed, Framed) {
        let (a, b) = UnixStream::pair().unwrap();
        (
            Framed::initialize(a).unwrap(),
            Framed::initialize(b).unwrap(),
        )
    }
    #[test]
    fn every_single_byte_fragment_is_buffered() {
        let (mut input, mut sender) = pair();
        let frame = Frame::request(
            7,
            &Operation::OpenContext {
                context: Uuid::now_v7(),
                seat: "seat/empty".into(),
                enabled: false,
            },
        )
        .unwrap();
        let mut bytes = frame.header().unwrap().to_vec();
        bytes.extend_from_slice(&frame.payload);
        let last = bytes.len() - 1;
        for (index, byte) in bytes.into_iter().enumerate() {
            sender.stream.write_all(&[byte]).unwrap();
            let result = input.receive().unwrap();
            assert_eq!(result.is_some(), index == last);
            if let Some(received) = result {
                assert_eq!(received.operation().unwrap(), frame.operation().unwrap());
            }
        }
    }
    #[test]
    fn response_descriptor_is_cloexec_and_final_copy_drops() {
        let (mut a, mut b) = pair();
        let request = Frame::request(
            1,
            &Operation::OpenConnection {
                context: Uuid::now_v7(),
                requester: crate::Requester {
                    pid: 1,
                    start_time: 1,
                },
                payload: vec![],
            },
        )
        .unwrap();
        let (endpoint, mut peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        a.queue(
            request
                .response(
                    Status::Success,
                    Uuid::now_v7().as_bytes().to_vec(),
                    Some(endpoint.into()),
                )
                .unwrap(),
        )
        .unwrap();
        assert!(a.flush().unwrap());
        let received = b.receive().unwrap().unwrap();
        assert_eq!(received.opcode, Opcode::OpenConnection);
        let descriptor = received.descriptor.unwrap();
        assert_ne!(
            unsafe { libc::fcntl(descriptor.as_raw_fd(), libc::F_GETFD) } & libc::FD_CLOEXEC,
            0
        );
        drop(descriptor);
        use std::io::Read;
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    }
    #[test]
    fn rejects_and_closes_unexpected_descriptors() {
        let (mut a, b) = pair();
        let request = Frame::request(1, &Operation::CloseContext(Uuid::now_v7())).unwrap();
        let (endpoint, mut peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        sendmsg::<()>(
            b.stream.as_raw_fd(),
            &[IoSlice::new(&request.header().unwrap())],
            &[ControlMessage::ScmRights(&[endpoint.as_raw_fd()])],
            MsgFlags::MSG_NOSIGNAL,
            None,
        )
        .unwrap();
        drop(endpoint);
        assert!(a.receive().is_err());
        use std::io::Read;
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        assert!(a.receive().is_err());
    }
    #[test]
    fn truncated_ancillary_owns_and_closes_every_installed_right() {
        let (mut a, b) = pair();
        let request = Frame::request(1, &Operation::CloseContext(Uuid::now_v7())).unwrap();
        let (endpoint, mut peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let rights = [endpoint.as_raw_fd(); 64];
        sendmsg::<()>(
            b.stream.as_raw_fd(),
            &[IoSlice::new(&request.header().unwrap())],
            &[ControlMessage::ScmRights(&rights)],
            MsgFlags::MSG_NOSIGNAL,
            None,
        )
        .unwrap();
        drop(endpoint);
        assert!(a.receive().is_err());
        use std::io::Read;
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    }
    #[test]
    fn partial_writes_transfer_rights_once_and_drop_temporary_endpoint() {
        let (mut a, mut b) = pair();
        let size = 2048i32;
        assert_eq!(
            unsafe {
                libc::setsockopt(
                    a.stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUF,
                    (&size as *const i32).cast(),
                    size_of::<i32>() as libc::socklen_t,
                )
            },
            0
        );
        let request = Frame::request(
            1,
            &Operation::OpenConnection {
                context: Uuid::now_v7(),
                requester: crate::Requester {
                    pid: 1,
                    start_time: 1,
                },
                payload: vec![],
            },
        )
        .unwrap();
        let (endpoint, mut peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let bytes = vec![42; crate::MAX_FRAME - crate::HEADER_LEN];
        a.queue(
            request
                .response(Status::Success, bytes.clone(), Some(endpoint.into()))
                .unwrap(),
        )
        .unwrap();
        assert!(!a.flush().unwrap());
        assert!(a.output.as_ref().unwrap().frame.descriptor.is_none());
        let mut result = None;
        for _ in 0..128 {
            if let Some(frame) = b.receive().unwrap() {
                result = Some(frame);
                break;
            }
            a.flush().unwrap();
        }
        let received = result.expect("bounded frame completed after backpressure");
        assert_eq!(received.payload, bytes);
        assert!(received.descriptor.is_some());
        drop(received);
        use std::io::Read;
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    }
    #[test]
    fn eof_is_control_loss_not_success() {
        let (mut a, b) = pair();
        drop(b);
        assert_eq!(
            a.receive().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
