// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    backlight::Catalog,
    core::{Core, Error, Result, err},
    identity::Identity,
};
use dbus::{
    Message,
    arg::{ArgType, PropMap, ReadAll, RefArg, Variant},
    channel::{BusType, Channel, MatchingReceiver, Sender},
    message::MatchRule,
    nonblock::{NonblockReply, Process, Proxy, SyncConnection},
};
use seat_power::{
    ACCESS, BUS_NAME, Event, OBJECT_PATH, OBSERVER, Operation, SKIP_INHIBITORS, SYSTEM,
    SYSTEM_NAME, SYSTEM_PATH, Snapshot,
};
use std::{
    cell::RefCell,
    ffi::CString,
    io,
    os::fd::{AsFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
pub struct State {
    pub core: Core,
    pub backlights: Catalog,
}
pub type Shared = Rc<RefCell<State>>;
const INTROSPECTION: &str = include_str!("../../lib-seat-power/dbus/org.SGLogin.SeatPowerd.xml");
fn introspection(path: &str) -> String {
    if path == SYSTEM_PATH {
        let (_, system) = INTROSPECTION
            .split_once("<node name=\"System\">")
            .expect("System introspection node");
        let (system, _) = system
            .split_once("</node>")
            .expect("end of System introspection node");
        format!("<node name=\"{SYSTEM_PATH}\">{system}</node>")
    } else {
        INTROSPECTION.into()
    }
}
pub struct Bus {
    pub connection: Arc<SyncConnection>,
    watched: async_io::Async<OwnedFd>,
    queue: async_channel::Receiver<(Message, Instant)>,
}
fn timer(at: Instant) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + Sync>> {
    Box::pin(async move {
        async_io::Timer::at(at).await;
    })
}
impl Bus {
    pub fn connect(address: Option<&str>) -> io::Result<Self> {
        let mut channel = if let Some(address) = address {
            let mut c = Channel::open_private(address).map_err(io::Error::other)?;
            c.register().map_err(io::Error::other)?;
            c
        } else {
            Channel::get_private(BusType::System).map_err(io::Error::other)?
        };
        channel.set_watch_enabled(true);
        let fd = unsafe { BorrowedFd::borrow_raw(channel.watch().fd) }.try_clone_to_owned()?;
        let watched = async_io::Async::new(fd)?;
        let mut c = SyncConnection::from(channel);
        c.set_timeout_maker(Some(timer));
        let connection = Arc::new(c);
        let (tx, queue) = async_channel::bounded(64);
        connection.start_receive(
            MatchRule::new_method_call(),
            Box::new(move |m, c| {
                if let Err(e) = tx.try_send((m, Instant::now())) {
                    let (m, _) = e.into_inner();
                    let _ = c.send(error_reply(
                        &m,
                        &err("LimitExceeded", "bounded bus queue is full"),
                    ));
                }
                true
            }),
        );
        Ok(Self {
            connection,
            watched,
            queue,
        })
    }
    pub async fn claim(&self) -> io::Result<()> {
        let proxy = Proxy::new(
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            Duration::from_secs(2),
            self.connection.clone(),
        );
        for name in [BUS_NAME, SYSTEM_NAME] {
            let (result,): (u32,) = proxy
                .method_call("org.freedesktop.DBus", "RequestName", (name, 4u32))
                .await
                .map_err(io::Error::other)?;
            if result != 1 {
                return Err(io::Error::other("power bus name is already owned"));
            }
        }
        Ok(())
    }
    pub async fn pump(&self) -> io::Result<()> {
        loop {
            let channel: &Channel = self.connection.as_ref().as_ref();
            channel
                .read_write(Some(Duration::ZERO))
                .map_err(|_| io::Error::other("bus disconnected"))?;
            for _ in 0..64 {
                let Some(m) = channel.pop_message() else {
                    break;
                };
                self.connection.process_one(m);
            }
            if channel.has_messages_to_send() {
                futures_lite::future::or(self.watched.writable(), async {
                    async_io::Timer::after(Duration::from_millis(5)).await;
                    Ok(())
                })
                .await?;
            } else {
                futures_lite::future::or(self.watched.readable(), async {
                    async_io::Timer::after(Duration::from_millis(5)).await;
                    Ok(())
                })
                .await?;
            }
        }
    }
    pub async fn requests(&self, state: Shared) -> io::Result<()> {
        while let Ok((m, received)) = self.queue.recv().await {
            let result = dispatch(&m, received, &self.connection, &state).await;
            let reply = result.unwrap_or_else(|e| error_reply(&m, &e));
            self.connection
                .send(reply)
                .map_err(|_| io::Error::other("bus reply send failed"))?;
        }
        Err(io::Error::other("bus queue stopped"))
    }
    pub fn publish(&self, state: &mut State) -> io::Result<()> {
        for event in state.core.events.drain(..) {
            let (member, value) = match event {
                Event::ActionStarting(op) => ("ActionStarting", op.action()),
                Event::ActionStopped(op) => ("ActionStopped", op.action()),
                Event::ButtonPressed(button) => ("ButtonPressed", button.name()),
                _ => continue,
            };
            let m = Message::new_signal(OBJECT_PATH, OBSERVER, member)
                .unwrap()
                .append1(value);
            self.connection
                .send(m)
                .map_err(|_| io::Error::other("signal send failed"))?;
        }
        if state.core.changed {
            state.core.changed = false;
            let p = properties(&state.core.snapshot());
            self.connection
                .send(
                    Message::new_signal(
                        OBJECT_PATH,
                        "org.freedesktop.DBus.Properties",
                        "PropertiesChanged",
                    )
                    .unwrap()
                    .append3(OBSERVER, p, Vec::<String>::new()),
                )
                .map_err(|_| io::Error::other("property signal send failed"))?;
        }
        if state.backlights.changed {
            state.backlights.changed = false;
            self.connection
                .send(Message::new_signal(OBJECT_PATH, OBSERVER, "BacklightsChanged").unwrap())
                .map_err(|_| io::Error::other("backlight signal send failed"))?;
        }
        Ok(())
    }
}
fn properties(s: &Snapshot) -> PropMap {
    let mut p = PropMap::new();
    let mut put = |k: &str, v: Box<dyn RefArg>| {
        p.insert(k.into(), Variant(v));
    };
    put("PreparingForSleep", Box::new(s.preparing_for_sleep));
    put("PreparingForShutdown", Box::new(s.preparing_for_shutdown));
    put("InhibitDelayMaxUSec", Box::new(s.inhibit_delay_max_usec));
    put("BlockInhibited", Box::new(s.block_inhibited.clone()));
    put("DelayInhibited", Box::new(s.delay_inhibited.clone()));
    put(
        "LidClosed",
        Box::new(s.lid_closed.map(i32::from).unwrap_or(-1)),
    );
    p
}
fn args<T: ReadAll>(m: &Message) -> Result<T> {
    let mut i = m.iter_init();
    let a = T::read(&mut i).map_err(|e| err("InvalidArgument", e))?;
    if i.arg_type() != ArgType::Invalid {
        return Err(err("InvalidArgument", "trailing arguments"));
    }
    Ok(a)
}
async fn credentials(m: &Message, c: &Arc<SyncConnection>) -> Result<(Identity, u32)> {
    let sender = m
        .sender()
        .filter(|s| s.starts_with(':'))
        .ok_or_else(|| err("NotAuthorized", "missing unique bus sender"))?
        .to_string();
    let proxy = Proxy::new(
        "org.freedesktop.DBus",
        "/org/freedesktop/DBus",
        Duration::from_secs(2),
        c.clone(),
    );
    let (p,): (PropMap,) = proxy
        .method_call(
            "org.freedesktop.DBus",
            "GetConnectionCredentials",
            (sender,),
        )
        .await
        .map_err(|e| err("NotAuthorized", e))?;
    let uid = p
        .get("UnixUserID")
        .and_then(|v| v.0.as_u64())
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| err("NotAuthorized", "bus UID unavailable"))?;
    let fd = p
        .get("ProcessFD")
        .and_then(|v| v.0.as_any().downcast_ref::<std::fs::File>())
        .ok_or_else(|| {
            err(
                "NotAuthorized",
                "authenticated bus ProcessFD required; numeric PID fallback forbidden",
            )
        })?;
    let identity = Identity::from_bus_fd(fd.as_fd().try_clone_to_owned()?)
        .map_err(|e| err("NotAuthorized", e))?;
    // Cross-check all available credentials; namespace/PID mismatch is not guessed.
    if p.get("ProcessID").and_then(|v| v.0.as_u64()) != Some(identity.requester.pid as u64) {
        return Err(err("NotAuthorized", "bus process namespace mismatch"));
    }
    Ok((identity, uid))
}
async fn dispatch(
    m: &Message,
    received: Instant,
    c: &Arc<SyncConnection>,
    state: &Shared,
) -> Result<Message> {
    let path = m.path().map(|s| s.to_string()).unwrap_or_default();
    let iface = m.interface().map(|s| s.to_string()).unwrap_or_default();
    let member = m.member().map(|s| s.to_string()).unwrap_or_default();
    if path != OBJECT_PATH && path != SYSTEM_PATH {
        return Err(err("NotFound", "unknown object"));
    }
    if iface == "org.freedesktop.DBus.Peer" && member == "Ping" {
        args::<()>(m)?;
        return Ok(m.method_return());
    }
    if iface == "org.freedesktop.DBus.Introspectable" && member == "Introspect" {
        args::<()>(m)?;
        return Ok(m.method_return().append1(introspection(&path)));
    }
    if path == OBJECT_PATH && iface == "org.freedesktop.DBus.Properties" {
        let props = properties(&state.borrow().core.snapshot());
        match member.as_str() {
            "GetAll" => {
                let (interface,): (String,) = args(m)?;
                if interface != OBSERVER {
                    return Err(err("InvalidArgument", "unknown property interface"));
                }
                return Ok(m.method_return().append1(props));
            }
            "Get" => {
                let (interface, name): (String, String) = args(m)?;
                if interface != OBSERVER {
                    return Err(err("InvalidArgument", "unknown property interface"));
                }
                let v = props
                    .into_iter()
                    .find(|(k, _)| k == &name)
                    .map(|(_, v)| v)
                    .ok_or_else(|| err("InvalidArgument", "unknown property"))?;
                return Ok(m.method_return().append1(v));
            }
            _ => return Err(err("NotAuthorized", "properties are read-only")),
        }
    }
    // Never trust destination aliases. Every System/Access operation authenticates
    // actual sender credentials, even calls addressed to the unique daemon name.
    let (identity, uid, access) = if iface == SYSTEM && path == SYSTEM_PATH {
        let (i, uid) = credentials(m, c).await?;
        if uid != 0 {
            return Err(err("NotAuthorized", "system route requires verified UID0"));
        }
        (Some(i), uid, None)
    } else if iface == ACCESS && path == OBJECT_PATH {
        let (i, uid) = credentials(m, c).await?;
        let key = state.borrow().core.authorize(&i)?;
        (Some(i), uid, Some(key))
    } else if iface == OBSERVER && path == OBJECT_PATH {
        (None, 0, None)
    } else {
        return Err(err("NotAuthorized", "interface/path route mismatch"));
    };
    if received.elapsed() > Duration::from_secs(3) {
        return Err(err("Busy", "unadmitted bus call expired"));
    }
    let operation = match member.as_str() {
        "CanSuspend" | "Suspend" => Some(Operation::Suspend),
        "CanPowerOff" | "PowerOff" | "PowerOffWithFlags" => Some(Operation::PowerOff),
        "CanReboot" | "Reboot" => Some(Operation::Reboot),
        _ => None,
    };
    if let Some(op) = operation {
        if member.starts_with("Can") {
            args::<()>(m)?;
            return Ok(m
                .method_return()
                .append1(state.borrow().core.capability(op)?));
        }
        if identity.is_none() {
            return Err(err("NotAuthorized", "observer cannot perform effects"));
        }
        let override_blocks = if member == "PowerOffWithFlags" {
            if iface != SYSTEM {
                return Err(err("NotAuthorized", "System route required"));
            }
            let (flags,): (u64,) = args(m)?;
            if flags & !SKIP_INHIBITORS != 0 {
                return Err(err("InvalidArgument", "unsupported poweroff flags"));
            }
            flags != 0
        } else {
            args::<()>(m)?;
            false
        };
        state
            .borrow_mut()
            .core
            .request(op, override_blocks, Instant::now())?;
        return Ok(m.method_return());
    }
    if identity.is_none() {
        return Err(err("NotAuthorized", "observer endpoint is read-only"));
    }
    match member.as_str() {
        "Inhibit" => {
            let (what, who, why, mode): (String, String, String, String) = args(m)?;
            let fd = state.borrow_mut().core.inhibit(
                access,
                identity.as_ref().unwrap(),
                uid,
                &what,
                &who,
                &why,
                &mode,
            )?;
            let fd = unsafe { dbus::arg::OwnedFd::from_raw_fd(fd.into_raw_fd()) };
            Ok(m.method_return().append1(fd))
        }
        "InhibitFor" if iface == SYSTEM => {
            let (what, who, why, mode, original_uid, original_pid): (
                String,
                String,
                String,
                String,
                u32,
                u32,
            ) = args(m)?;
            let fd = state.borrow_mut().core.inhibit_for(
                None,
                identity.as_ref().unwrap(),
                uid,
                &what,
                &who,
                &why,
                &mode,
                Some((original_uid, original_pid)),
            )?;
            let fd = unsafe { dbus::arg::OwnedFd::from_raw_fd(fd.into_raw_fd()) };
            Ok(m.method_return().append1(fd))
        }
        "ListInhibitorDetails" if iface == SYSTEM => {
            args::<()>(m)?;
            Ok(m.method_return()
                .append1(state.borrow().core.inhibitor_details()))
        }
        "ListInhibitors" => {
            args::<()>(m)?;
            Ok(m.method_return()
                .append1(state.borrow().core.list_inhibitors()))
        }
        "ListBacklights" => {
            args::<()>(m)?;
            Ok(m.method_return()
                .append1(state.borrow_mut().backlights.list()?))
        }
        "GetBrightness" => {
            let (id,): (String,) = args(m)?;
            let (v, max) = state.borrow_mut().backlights.get(&id)?;
            Ok(m.method_return().append2(v, max))
        }
        "SetBrightness" => {
            let (id, value): (String, u32) = args(m)?;
            let actual = state.borrow_mut().backlights.set(&id, value)?;
            Ok(m.method_return().append1(actual))
        }
        _ => Err(err("InvalidArgument", "unknown method")),
    }
}
fn error_reply(m: &Message, e: &Error) -> Message {
    m.error(
        &dbus::strings::ErrorName::new(format!("org.SGLogin.SeatPowerd.Error.{}", e.name)).unwrap(),
        &CString::new(e.text.replace('\0', "?")).unwrap(),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_arguments_and_unknown_properties() {
        let m = Message::new_method_call(BUS_NAME, OBJECT_PATH, OBSERVER, "CanSuspend")
            .unwrap()
            .append1(1u32);
        assert!(args::<()>(&m).is_err());
        let s = Snapshot {
            preparing_for_sleep: false,
            preparing_for_shutdown: false,
            inhibit_delay_max_usec: 5_000_000,
            block_inhibited: "sleep".into(),
            delay_inhibited: String::new(),
            lid_closed: None,
        };
        let p = properties(&s);
        assert_eq!(p["InhibitDelayMaxUSec"].0.as_u64(), Some(5_000_000));
        assert_eq!(p["LidClosed"].0.as_i64(), Some(-1));
    }
}
