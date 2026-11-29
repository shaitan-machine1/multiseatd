//! Synchronous all-seat native SDK. No executor, hidden thread or autostart.
//! Handles pin a root-owned unique bus owner and are creating-process affine.
pub mod contract;
mod ffi;
mod id;
pub mod launch;
pub use contract::{
    AUTHORITY_ENV, BUS_NAME, ContextInfo, DEFAULT_TIMEOUT, ErrorKind, INTERFACE_NAME,
    INTROSPECTION, OBJECT_PATH, validate_seat,
};
use dbus::{
    Message,
    arg::{AppendAll, ReadAll},
    blocking::{BlockingSender, Connection},
    channel::{BusType, Channel},
};
pub use id::{ContextId, InvalidId};
use std::{
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub struct Context {
    pub id: ContextId,
    authority: OwnedFd,
}
impl AsFd for Context {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.authority.as_fd()
    }
}
impl Context {
    pub fn into_authority(self) -> OwnedFd {
        self.authority
    }
}
#[derive(Debug)]
pub struct SeatConnection {
    pub id: ContextId,
    descriptor: OwnedFd,
}
impl AsFd for SeatConnection {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.descriptor.as_fd()
    }
}
impl SeatConnection {
    pub fn into_fd(self) -> OwnedFd {
        self.descriptor
    }
}

/// Caller-driven readiness; buffered messages require dispatch even without fd events.
#[derive(Clone, Copy, Debug)]
pub struct PollState {
    pub fd: i32,
    pub events: i16,
    pub buffered: bool,
}
pub struct Client {
    connection: Connection,
    timeout: Duration,
    owner: String,
    creator: u32,
    buffered: std::cell::Cell<bool>,
}
impl Client {
    pub fn system() -> Result<Self, dbus::Error> {
        Self::system_with_timeout(DEFAULT_TIMEOUT)
    }
    pub fn system_with_timeout(timeout: Duration) -> Result<Self, dbus::Error> {
        Self::from_channel(Channel::get_private(BusType::System)?, timeout)
    }
    /// Explicit caller-selected test/private-bus path; never changes environment.
    pub fn for_address(address: &str, timeout: Duration) -> Result<Self, dbus::Error> {
        let mut channel = Channel::open_private(address)?;
        channel.register()?;
        Self::from_channel(channel, timeout)
    }
    pub fn from_channel(mut channel: Channel, timeout: Duration) -> Result<Self, dbus::Error> {
        if timeout.is_zero() || timeout > Duration::from_secs(300) {
            return Err(ErrorKind::InvalidArgument.error("timeout must be within (0, 300s]"));
        }
        channel.set_watch_enabled(true);
        let connection = Connection::from(channel);
        let deadline = Instant::now() + timeout;
        let (owner,): (String,) = bus_call(&connection, deadline, "GetNameOwner", (BUS_NAME,))?;
        if !owner.starts_with(':') {
            return Err(ErrorKind::NotAuthorized.error("invalid unique owner"));
        }
        let (uid,): (u32,) = bus_call(&connection, deadline, "GetConnectionUnixUser", (&owner,))?;
        if uid != 0 {
            return Err(ErrorKind::NotAuthorized.error("seat-contextd is not root-owned"));
        }
        for rule in [
            format!(
                "type='signal',sender='{owner}',path='{OBJECT_PATH}',interface='{INTERFACE_NAME}',member='StateChanged'"
            ),
            format!(
                "type='signal',sender='org.freedesktop.DBus',interface='org.freedesktop.DBus',member='NameOwnerChanged',arg0='{BUS_NAME}'"
            ),
        ] {
            bus_call::<_, ()>(&connection, deadline, "AddMatch", (rule,))?;
        }
        Ok(Self {
            connection,
            timeout,
            owner,
            creator: std::process::id(),
            buffered: std::cell::Cell::new(true),
        })
    }
    pub fn owner(&self) -> &str {
        &self.owner
    }
    pub fn timeout(&self) -> Duration {
        self.timeout
    }
    fn affine(&self) -> Result<(), dbus::Error> {
        if self.creator == std::process::id() {
            Ok(())
        } else {
            Err(ErrorKind::NotAuthorized.error("SDK handle used after fork"))
        }
    }
    pub fn verify_owner(&self) -> Result<(), dbus::Error> {
        self.affine()?;
        self.buffered.set(true);
        let (current,): (String,) = bus_call(
            &self.connection,
            Instant::now() + self.timeout,
            "GetNameOwner",
            (BUS_NAME,),
        )?;
        if current != self.owner {
            return Err(
                ErrorKind::NotReady.error("seat-contextd owner changed; create a fresh client")
            );
        }
        Ok(())
    }
    fn call<A: AppendAll, R: ReadAll>(&self, member: &str, args: A) -> Result<R, dbus::Error> {
        self.affine()?;
        self.buffered.set(true);
        let deadline = Instant::now() + self.timeout;
        let (current,): (String,) =
            bus_call(&self.connection, deadline, "GetNameOwner", (BUS_NAME,))?;
        if current != self.owner {
            return Err(
                ErrorKind::NotReady.error("seat-contextd owner changed; create a fresh client")
            );
        }
        let mut message =
            Message::new_method_call(&self.owner, OBJECT_PATH, INTERFACE_NAME, member)
                .map_err(|e| ErrorKind::InvalidArgument.error(&e))?;
        message.set_auto_start(false);
        message.append_all(args);
        self.connection
            .send_with_reply_and_block(message, remaining(deadline)?)?
            .read_all()
    }
    pub fn create_context(&self, seat: &str, vt: u32) -> Result<Context, dbus::Error> {
        validate_seat(seat).map_err(|e| ErrorKind::InvalidArgument.error(&e.to_string()))?;
        if vt > 63 {
            return Err(ErrorKind::InvalidArgument.error("invalid VT"));
        }
        let (authority, id): (dbus::arg::OwnedFd, String) =
            self.call("CreateContext", (seat, vt))?;
        let authority = owned_fd(authority);
        launch::inheritable(authority.as_fd(), false)
            .and_then(|()| validate_root_stream(authority.as_fd()))
            .map_err(|e| ErrorKind::NotReady.error(&e.to_string()))?;
        Ok(Context {
            id: parse_id(&id)?,
            authority,
        })
    }
    pub fn activate_context(&self, id: ContextId) -> Result<(), dbus::Error> {
        self.call("ActivateContext", (id.to_string(),))
    }
    pub fn deactivate_context(&self, id: ContextId) -> Result<(), dbus::Error> {
        self.call("DeactivateContext", (id.to_string(),))
    }
    pub fn move_to_foreground(&self, id: ContextId) -> Result<(), dbus::Error> {
        self.call("MoveToForeground", (id.to_string(),))
    }
    pub fn remove_context(&self, authority: BorrowedFd<'_>) -> Result<(), dbus::Error> {
        self.call("RemoveContext", (wire_fd(authority)?,))
    }
    pub fn remove_context_by_id(&self, id: ContextId) -> Result<(), dbus::Error> {
        self.call("RemoveContextById", (id.to_string(),))
    }
    pub fn open_connection(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        payload: &[u8],
    ) -> Result<SeatConnection, dbus::Error> {
        validate_open(service, payload)?;
        let (id, descriptor): (String, dbus::arg::OwnedFd) =
            self.call("OpenConnection", (service, wire_fd(authority)?, payload))?;
        let descriptor = owned_fd(descriptor);
        launch::inheritable(descriptor.as_fd(), false)
            .map_err(|e| ErrorKind::NotReady.error(&e.to_string()))?;
        if service == "seat-deviced" {
            validate_root_stream(descriptor.as_fd())
                .map_err(|e| ErrorKind::NotReady.error(&e.to_string()))?;
        }
        Ok(SeatConnection {
            id: parse_id(&id)?,
            descriptor,
        })
    }
    pub fn open_access(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        payload: &[u8],
    ) -> Result<ContextId, dbus::Error> {
        validate_open(service, payload)?;
        let (id,): (String,) = self.call("OpenAccess", (service, wire_fd(authority)?, payload))?;
        parse_id(&id)
    }
    pub fn close_access(
        &self,
        service: &str,
        authority: BorrowedFd<'_>,
        access: ContextId,
    ) -> Result<(), dbus::Error> {
        validate_open(service, &[])?;
        self.call(
            "CloseAccess",
            (service, wire_fd(authority)?, access.to_string()),
        )
    }
    pub fn open_acl_access(
        &self,
        authority: BorrowedFd<'_>,
        uid: u32,
    ) -> Result<ContextId, dbus::Error> {
        if uid == u32::MAX {
            return Err(ErrorKind::InvalidArgument.error("invalid UID"));
        }
        let mut payload = vec![1];
        payload.extend_from_slice(&uid.to_be_bytes());
        self.open_access("seat-deviced", authority, &payload)
    }
    pub fn get_context(&self, id: ContextId) -> Result<ContextInfo, dbus::Error> {
        let (info,): (ContextInfo,) = self.call("GetContext", (id.to_string(),))?;
        Ok(info)
    }
    pub fn get_seat_metadata(&self, id: ContextId) -> Result<(String, u32), dbus::Error> {
        let result: (String, u32) = self.call("GetSeatMetadata", (id.to_string(),))?;
        validate_seat(&result.0).map_err(|e| ErrorKind::NotReady.error(&e.to_string()))?;
        if result.1 > 63 {
            return Err(ErrorKind::NotReady.error("invalid returned VT"));
        }
        Ok(result)
    }
    pub fn get_context_by_master_pid(
        &self,
        seat: &str,
        pid: u32,
        start: u64,
    ) -> Result<ContextInfo, dbus::Error> {
        validate_seat(seat).map_err(|e| ErrorKind::InvalidArgument.error(&e.to_string()))?;
        if pid == 0 || pid > i32::MAX as u32 || start == 0 {
            return Err(ErrorKind::InvalidArgument.error("invalid master fingerprint"));
        }
        let (info,): (ContextInfo,) = self.call("GetContextByMasterPid", (seat, pid, start))?;
        if info.seat != seat || info.master_pid != pid || info.master_start_time != start {
            return Err(ErrorKind::NotReady.error("master lookup returned mismatched facts"));
        }
        Ok(info)
    }
    pub fn list_contexts(&self) -> Result<Vec<ContextInfo>, dbus::Error> {
        let (contexts,): (Vec<ContextInfo>,) = self.call("ListContexts", ())?;
        if contexts.len() > contract::MAX_CONTEXTS {
            return Err(ErrorKind::LimitExceeded.error("oversized context list"));
        }
        let mut ids = std::collections::BTreeSet::new();
        if contexts.iter().any(|info| !ids.insert(info.id)) {
            return Err(ErrorKind::NotReady.error("duplicate context in inventory"));
        }
        Ok(contexts)
    }
    pub fn poll_state(&self) -> Result<PollState, dbus::Error> {
        Ok(PollState {
            fd: self.poll_fd()?,
            events: self.poll_events()?,
            buffered: self.buffered.get(),
        })
    }
    /// Borrow the bus descriptor for caller-owned poll integration.
    pub fn poll_fd(&self) -> Result<i32, dbus::Error> {
        self.affine()?;
        Ok(self.connection.channel().watch().fd)
    }
    pub fn poll_events(&self) -> Result<i16, dbus::Error> {
        self.affine()?;
        let watch = self.connection.channel().watch();
        Ok(if watch.read { libc::POLLIN } else { 0 } | if watch.write { libc::POLLOUT } else { 0 })
    }
    /// Drain bounded invalidation hints. Never cache facts or perform repairs.
    pub fn dispatch(&self) -> Result<bool, dbus::Error> {
        self.affine()?;
        let channel = self.connection.channel();
        channel
            .read_write(Some(Duration::ZERO))
            .map_err(|_| ErrorKind::NotReady.error("bus disconnected"))?;
        let mut changed = false;
        self.buffered.set(true);
        for _ in 0..128 {
            let Some(message) = channel.pop_message() else {
                self.buffered.set(false);
                break;
            };
            let sender = message.sender().map(|s| s.to_string()).unwrap_or_default();
            if sender == self.owner
                && message.interface().as_deref() == Some(INTERFACE_NAME)
                && message.member().as_deref() == Some("StateChanged")
            {
                let _: u64 = message.read1()?;
                changed = true;
            } else if sender == "org.freedesktop.DBus"
                && message.interface().as_deref() == Some("org.freedesktop.DBus")
                && message.member().as_deref() == Some("NameOwnerChanged")
            {
                let (name, _, owner): (String, String, String) = message.read3()?;
                if name == BUS_NAME && owner != self.owner {
                    return Err(ErrorKind::NotReady.error("seat-contextd owner changed"));
                }
            }
        }
        Ok(changed)
    }
}
fn validate_open(service: &str, payload: &[u8]) -> Result<(), dbus::Error> {
    if service.is_empty()
        || service.len() > 63
        || !service
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        || payload.len() > contract::MAX_PAYLOAD
    {
        Err(ErrorKind::InvalidArgument.error("invalid service or oversized payload"))
    } else {
        Ok(())
    }
}
fn remaining(deadline: Instant) -> Result<Duration, dbus::Error> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| ErrorKind::Busy.error("call deadline expired"))
}
fn bus_call<A: AppendAll, R: ReadAll>(
    connection: &Connection,
    deadline: Instant,
    method: &str,
    args: A,
) -> Result<R, dbus::Error> {
    let mut message = Message::new_method_call(
        "org.freedesktop.DBus",
        "/org/freedesktop/DBus",
        "org.freedesktop.DBus",
        method,
    )
    .unwrap();
    message.set_auto_start(false);
    message.append_all(args);
    connection
        .send_with_reply_and_block(message, remaining(deadline)?)?
        .read_all()
}
fn wire_fd(fd: BorrowedFd<'_>) -> Result<dbus::arg::OwnedFd, dbus::Error> {
    let owned = fd
        .try_clone_to_owned()
        .map_err(|e| ErrorKind::InvalidArgument.error(&e.to_string()))?;
    Ok(unsafe { dbus::arg::OwnedFd::from_raw_fd(owned.into_raw_fd()) })
}
fn owned_fd(fd: dbus::arg::OwnedFd) -> OwnedFd {
    unsafe { OwnedFd::from_raw_fd(fd.into_raw_fd()) }
}
fn parse_id(text: &str) -> Result<ContextId, dbus::Error> {
    text.parse()
        .map_err(|_| ErrorKind::NotReady.error("invalid UUID in daemon reply"))
}

/// Duplicate, but never consume/unset, the trusted service's retained authority.
/// Mark the original close-on-exec before handing it to any service library.
pub fn authority_from_environment() -> io::Result<OwnedFd> {
    let value = std::env::var(AUTHORITY_ENV).map_err(|_| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "no retained context authority",
        )
    })?;
    duplicate_authority(parse_authority_number(&value)?)
}
fn duplicate_authority(original: i32) -> io::Result<OwnedFd> {
    // The environment is untrusted input, not a valid BorrowedFd. Duplicate
    // through the kernel first, so stale numbers fail without a Rust FD borrow.
    let raw = unsafe { libc::fcntl(original, libc::F_DUPFD_CLOEXEC, 3) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let duplicate = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut kind = 0i32;
    let mut len = size_of::<i32>() as libc::socklen_t;
    if unsafe {
        libc::getsockopt(
            raw,
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            (&mut kind as *mut i32).cast(),
            &mut len,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    if kind != libc::SOCK_STREAM {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "authority is not a stream",
        ));
    }
    let mut domain = 0i32;
    len = size_of::<i32>() as libc::socklen_t;
    if unsafe {
        libc::getsockopt(
            raw,
            libc::SOL_SOCKET,
            libc::SO_DOMAIN,
            (&mut domain as *mut i32).cast(),
            &mut len,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    if domain != libc::AF_UNIX {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "authority is not a Unix socket",
        ));
    }
    // The trusted service retains the original throughout this call. Never
    // consume it, change its socket status flags, or unset its environment.
    let flags = unsafe { libc::fcntl(original, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(original, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(duplicate)
}
fn validate_root_stream(fd: BorrowedFd<'_>) -> io::Result<()> {
    let raw = fd.as_raw_fd();
    for (option, expected) in [
        (libc::SO_TYPE, libc::SOCK_STREAM),
        (libc::SO_DOMAIN, libc::AF_UNIX),
    ] {
        let mut value = 0i32;
        let mut len = size_of::<i32>() as libc::socklen_t;
        if unsafe {
            libc::getsockopt(
                raw,
                libc::SOL_SOCKET,
                option,
                (&mut value as *mut i32).cast(),
                &mut len,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        if value != expected {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid native endpoint socket",
            ));
        }
    }
    let mut peer: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    if unsafe {
        libc::getsockopt(
            raw,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut peer as *mut libc::ucred).cast(),
            &mut len,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    if peer.uid != 0 || peer.pid <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "native endpoint is not root-owned",
        ));
    }
    Ok(())
}
fn parse_authority_number(value: &str) -> io::Result<i32> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid authority descriptor number",
        ));
    }
    value
        .parse::<i32>()
        .ok()
        .filter(|fd| *fd > 2)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "authority must be a nonstandard descriptor",
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retained_authority_is_duplicated_and_both_descriptors_are_cloexec() {
        let (original, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
        launch::inheritable(original.as_fd(), true).unwrap();
        let duplicate = duplicate_authority(original.as_raw_fd()).unwrap();
        assert_ne!(original.as_raw_fd(), duplicate.as_raw_fd());
        for raw in [original.as_raw_fd(), duplicate.as_raw_fd()] {
            assert_ne!(
                unsafe { libc::fcntl(raw, libc::F_GETFD) } & libc::FD_CLOEXEC,
                0
            );
        }
        drop(duplicate);
        assert!(unsafe { libc::fcntl(original.as_raw_fd(), libc::F_GETFD) } >= 0);
    }
    #[test]
    fn invalid_authority_descriptors_are_errors_not_borrowed_fds() {
        assert_eq!(
            duplicate_authority(i32::MAX).unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
        let file = tempfile::tempfile().unwrap();
        assert!(duplicate_authority(file.as_raw_fd()).is_err());
        let (datagram, _peer) = std::os::unix::net::UnixDatagram::pair().unwrap();
        assert!(duplicate_authority(datagram.as_raw_fd()).is_err());
        assert!(validate_root_stream(file.as_fd()).is_err());
        assert!(validate_root_stream(datagram.as_fd()).is_err());
        let (stream, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
        assert_eq!(
            validate_root_stream(stream.as_fd()).is_ok(),
            unsafe { libc::geteuid() } == 0
        );
    }
    #[test]
    fn authority_number_is_strict_and_never_standard_io() {
        for input in ["", "0", "1", "2", "-1", "+3", " 3", "3x", "2147483648"] {
            assert!(parse_authority_number(input).is_err());
        }
        assert_eq!(parse_authority_number("3").unwrap(), 3);
    }
    #[test]
    fn generic_payload_limits_and_service_routing() {
        assert!(validate_open("seat-deviced", &[]).is_ok());
        for name in ["", "../seat-deviced", "org.SGLogin.Power", "/tmp/socket"] {
            assert!(validate_open(name, &[]).is_err());
        }
        assert!(validate_open("seat-deviced", &vec![0; contract::MAX_PAYLOAD + 1]).is_err());
    }
}
