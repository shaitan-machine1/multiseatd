//! One nonblocking bus pump; bounded admission and explicit caller credentials.
//! The parent owns admitted work through reply expiry. No SDK-side executor.
use crate::{
    manager::{EFFECT_LIMIT, Error, Manager},
    master::Master,
};
use async_executor::LocalExecutor;
use dbus::{
    Message,
    arg::{ArgType, ReadAll},
    channel::{BusType, Channel, MatchingReceiver, Sender},
    message::MatchRule,
    nonblock::{NonblockReply, Process, Proxy, SyncConnection},
};
use seat_context::{BUS_NAME, ContextId, ErrorKind, INTERFACE_NAME, INTROSPECTION, OBJECT_PATH};
use seat_control::Requester;
use std::{
    ffi::CString,
    io,
    os::fd::{AsFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};

pub struct Request {
    pub message: Message,
    pub received: Instant,
}
pub struct Bus {
    pub connection: Arc<SyncConnection>,
    watched: async_io::Async<OwnedFd>,
    pub requests: async_channel::Receiver<Request>,
}
fn timer(at: Instant) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + Sync>> {
    Box::pin(async move {
        async_io::Timer::at(at).await;
    })
}
impl Bus {
    pub fn connect(address: Option<&str>) -> io::Result<Self> {
        let mut channel = if let Some(address) = address {
            let mut channel = Channel::open_private(address).map_err(io::Error::other)?;
            channel.register().map_err(io::Error::other)?;
            channel
        } else {
            Channel::get_private(BusType::System).map_err(io::Error::other)?
        };
        channel.set_watch_enabled(true);
        let descriptor =
            unsafe { BorrowedFd::borrow_raw(channel.watch().fd) }.try_clone_to_owned()?;
        let watched = async_io::Async::new(descriptor)?;
        let mut connection = SyncConnection::from(channel);
        connection.set_timeout_maker(Some(timer));
        let connection = Arc::new(connection);
        let (sender, requests) = async_channel::bounded(64);
        connection.start_receive(
            MatchRule::new_method_call(),
            Box::new(move |message, connection| {
                if let Err(error) = sender.try_send(Request {
                    message,
                    received: Instant::now(),
                }) {
                    let request = error.into_inner();
                    let _ = connection.send(error_reply(
                        &request.message,
                        &Error {
                            kind: ErrorKind::LimitExceeded,
                            text: "bounded D-Bus admission queue is full".into(),
                        },
                    ));
                }
                true
            }),
        );
        Ok(Self {
            connection,
            watched,
            requests,
        })
    }
    pub async fn claim(&self) -> io::Result<()> {
        let proxy = Proxy::new(
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            Duration::from_secs(2),
            self.connection.clone(),
        );
        let (result,): (u32,) = proxy
            .method_call("org.freedesktop.DBus", "RequestName", (BUS_NAME, 4u32))
            .await
            .map_err(io::Error::other)?;
        if result != 1 {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "seat-contextd bus name already owned",
            ));
        }
        Ok(())
    }
    pub async fn pump(&self) -> io::Result<()> {
        loop {
            let channel: &Channel = self.connection.as_ref().as_ref();
            channel
                .read_write(Some(Duration::ZERO))
                .map_err(|_| io::Error::other("system bus disconnected"))?;
            // Bound incoming work before yielding so native/authority/ACK sources
            // cannot be starved by an untrusted sender flooding the bus.
            for _ in 0..64 {
                let Some(message) = channel.pop_message() else {
                    break;
                };
                self.connection.process_one(message);
            }
            if channel.has_messages_to_send() {
                futures_lite::future::or(self.watched.writable(), async {
                    async_io::Timer::after(Duration::from_millis(5)).await;
                    Ok(())
                })
                .await?;
            } else {
                // Explicit timer also wakes queued output from request workers.
                futures_lite::future::or(self.watched.readable(), async {
                    async_io::Timer::after(Duration::from_millis(5)).await;
                    Ok(())
                })
                .await?;
            }
        }
    }
    pub fn spawn_requests(&self, executor: &Rc<LocalExecutor<'static>>, manager: Arc<Manager>) {
        let queue = self.requests.clone();
        let connection = self.connection.clone();
        let tasks = executor.clone();
        executor
            .spawn(async move {
                let permits = Arc::new(async_lock::Semaphore::new(64));
                while let Ok(request) = queue.recv().await {
                    let permit = permits.clone().acquire_arc().await;
                    let connection = connection.clone();
                    let manager = manager.clone();
                    tasks
                        .spawn(async move {
                            let _permit = permit;
                            let result = dispatch(&request, &connection, &manager).await;
                            let reply = result
                                .unwrap_or_else(|error| error_reply(&request.message, &error));
                            // libdbus takes ownership of FD message contents. This future
                            // never retries an admitted operation after reply failure.
                            let _ = connection.send(reply);
                        })
                        .detach();
                }
            })
            .detach();
    }
    pub fn changed(&self, revision: u64) -> io::Result<()> {
        self.connection
            .send(
                Message::new_signal(OBJECT_PATH, INTERFACE_NAME, "StateChanged")
                    .map_err(io::Error::other)?
                    .append1(revision),
            )
            .map(|_| ())
            .map_err(|_| io::Error::other("state hint send failed"))
    }
}
fn arguments<T: ReadAll>(message: &Message) -> Result<T, Error> {
    let mut iter = message.iter_init();
    let args = T::read(&mut iter).map_err(|e| invalid(e.to_string()))?;
    if iter.arg_type() != ArgType::Invalid {
        return Err(invalid("trailing method arguments"));
    }
    Ok(args)
}
fn invalid(text: impl ToString) -> Error {
    Error {
        kind: ErrorKind::InvalidArgument,
        text: text.to_string(),
    }
}
fn unauthorized(text: impl ToString) -> Error {
    Error {
        kind: ErrorKind::NotAuthorized,
        text: text.to_string(),
    }
}
fn id(text: &str) -> Result<ContextId, Error> {
    text.parse()
        .map_err(|_| invalid("expected canonical UUIDv7"))
}
async fn credentials(
    message: &Message,
    connection: &Arc<SyncConnection>,
) -> Result<dbus::arg::PropMap, Error> {
    let sender = message
        .sender()
        .ok_or_else(|| unauthorized("missing unique sender"))?
        .to_string();
    if !sender.starts_with(':') {
        return Err(unauthorized("sender is not unique"));
    }
    let proxy = Proxy::new(
        "org.freedesktop.DBus",
        "/org/freedesktop/DBus",
        Duration::from_secs(2),
        connection.clone(),
    );
    let (credentials,): (dbus::arg::PropMap,) = proxy
        .method_call(
            "org.freedesktop.DBus",
            "GetConnectionCredentials",
            (sender,),
        )
        .await
        .map_err(unauthorized)?;
    Ok(credentials)
}
fn process(credentials: &dbus::arg::PropMap) -> Result<Arc<Master>, Error> {
    let fd = credentials
        .get("ProcessFD")
        .and_then(|value| value.0.as_any().downcast_ref::<std::fs::File>())
        .ok_or_else(|| {
            unauthorized("authenticated bus ProcessFD required; no numeric-PID fallback")
        })?;
    Master::acquire(fd.as_fd().try_clone_to_owned().map_err(unauthorized)?).map_err(unauthorized)
}
fn wire_fd(fd: OwnedFd) -> dbus::arg::OwnedFd {
    unsafe { dbus::arg::OwnedFd::from_raw_fd(fd.into_raw_fd()) }
}
fn owned_fd(fd: dbus::arg::OwnedFd) -> OwnedFd {
    unsafe { OwnedFd::from_raw_fd(fd.into_raw_fd()) }
}
async fn dispatch(
    request: &Request,
    connection: &Arc<SyncConnection>,
    manager: &Manager,
) -> Result<Message, Error> {
    let message = &request.message;
    if message.path().as_deref() != Some(OBJECT_PATH) {
        return Err(invalid("unknown object path"));
    }
    let interface = message
        .interface()
        .map(|value| value.to_string())
        .unwrap_or_default();
    let member = message
        .member()
        .map(|value| value.to_string())
        .unwrap_or_default();
    if interface == "org.freedesktop.DBus.Introspectable" && member == "Introspect" {
        arguments::<()>(message)?;
        return Ok(message.method_return().append1(INTROSPECTION));
    }
    if interface == "org.freedesktop.DBus.Peer" && member == "Ping" {
        arguments::<()>(message)?;
        return Ok(message.method_return());
    }
    if interface != INTERFACE_NAME {
        return Err(invalid("unknown interface"));
    }
    let at = request.received + EFFECT_LIMIT;
    if Instant::now() >= at {
        return Err(Error {
            kind: ErrorKind::Busy,
            text: "unadmitted request expired".into(),
        });
    }
    let root = matches!(
        member.as_str(),
        "CreateContext"
            | "ActivateContext"
            | "DeactivateContext"
            | "MoveToForeground"
            | "RemoveContextById"
    );
    let needs_process = matches!(
        member.as_str(),
        "CreateContext" | "OpenConnection" | "OpenAccess"
    );
    let credential = if root || needs_process {
        Some(credentials(message, connection).await?)
    } else {
        None
    };
    if root
        && credential
            .as_ref()
            .and_then(|c| c.get("UnixUserID"))
            .and_then(|v| v.0.as_u64())
            != Some(0)
    {
        return Err(unauthorized("authenticated root is required"));
    }
    let requester = if needs_process {
        Some(process(credential.as_ref().unwrap())?)
    } else {
        None
    };
    // Credential lookup consumed part of the same admission/effect budget.
    if Instant::now() >= at {
        return Err(Error {
            kind: ErrorKind::Busy,
            text: "credential/admission deadline expired".into(),
        });
    }
    match member.as_str() {
        "CreateContext" => {
            let (seat, vt): (String, u32) = arguments(message)?;
            let (authority, id) = manager.create_context(&seat, vt, requester.unwrap())?;
            Ok(message
                .method_return()
                .append2(wire_fd(authority), id.to_string()))
        }
        "ActivateContext" | "DeactivateContext" | "MoveToForeground" | "RemoveContextById" => {
            let (text,): (String,) = arguments(message)?;
            let id = id(&text)?;
            match member.as_str() {
                "ActivateContext" => manager.activate(id, at).await?,
                "DeactivateContext" => manager.deactivate(id, at).await?,
                "MoveToForeground" => manager.move_to_foreground(id, at).await?,
                _ => manager.remove(id, at).await?,
            }
            Ok(message.method_return())
        }
        "RemoveContext" => {
            let (authority,): (dbus::arg::OwnedFd,) = arguments(message)?;
            manager
                .remove_authority(owned_fd(authority).as_fd(), at)
                .await?;
            Ok(message.method_return())
        }
        "OpenConnection" | "OpenAccess" => {
            let (service, authority, payload): (String, dbus::arg::OwnedFd, Vec<u8>) =
                arguments(message)?;
            let requester = requester.unwrap();
            let fingerprint = Requester {
                pid: requester.pid,
                start_time: requester.start_time,
            };
            if !requester.is_alive().map_err(unauthorized)? {
                return Err(unauthorized("requester exited before admission"));
            }
            let (id, descriptor) = manager
                .open(
                    &service,
                    owned_fd(authority).as_fd(),
                    fingerprint,
                    payload,
                    member == "OpenConnection",
                    at,
                )
                .await?;
            if let Some(descriptor) = descriptor {
                Ok(message
                    .method_return()
                    .append2(id.to_string(), wire_fd(descriptor)))
            } else {
                Ok(message.method_return().append1(id.to_string()))
            }
        }
        "CloseAccess" => {
            let (service, authority, access): (String, dbus::arg::OwnedFd, String) =
                arguments(message)?;
            manager
                .close_access(&service, owned_fd(authority).as_fd(), id(&access)?, at)
                .await?;
            Ok(message.method_return())
        }
        "GetContext" => {
            let (text,): (String,) = arguments(message)?;
            Ok(message
                .method_return()
                .append1(manager.get_context(id(&text)?)?))
        }
        "GetSeatMetadata" => {
            let (text,): (String,) = arguments(message)?;
            let info = manager.get_context(id(&text)?)?;
            Ok(message.method_return().append2(info.seat, info.vt))
        }
        "GetContextByMasterPid" => {
            let (seat, pid, start): (String, u32, u64) = arguments(message)?;
            Ok(message
                .method_return()
                .append1(manager.by_master(&seat, pid, start)?))
        }
        "ListSeats" => {
            arguments::<()>(message)?;
            Ok(message.method_return().append1(manager.list_seats()?))
        }
        "ListContexts" => {
            arguments::<()>(message)?;
            Ok(message.method_return().append1(manager.list_contexts()?))
        }
        _ => Err(invalid("unknown method")),
    }
}
fn error_reply(message: &Message, error: &Error) -> Message {
    message.error(
        &dbus::strings::ErrorName::new(error.kind.name()).unwrap(),
        &CString::new(error.text.replace('\0', "?")).unwrap(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn method_arguments_are_exact() {
        let call = Message::new_method_call(BUS_NAME, OBJECT_PATH, INTERFACE_NAME, "CreateContext")
            .unwrap();
        assert!(arguments::<(String, u32)>(&call.append2("seat", 0u32)).is_ok());
        let call = Message::new_method_call(BUS_NAME, OBJECT_PATH, INTERFACE_NAME, "CreateContext")
            .unwrap();
        assert!(arguments::<(String, u32)>(&call.append3("seat", 0u32, 1u32)).is_err());
    }
}
