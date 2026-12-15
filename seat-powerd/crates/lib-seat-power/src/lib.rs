// SPDX-License-Identifier: GPL-3.0-only
//! Native synchronous power SDK. No threads, runtime, implicit effect retry or
//! autostart. Handles belong to their creating process; integrate poll/dispatch.
use dbus::{
    Message,
    arg::{AppendAll, PropMap, ReadAll},
    blocking::{BlockingSender, Connection},
    channel::{BusType, Channel},
};
use std::{
    os::fd::{AsFd, FromRawFd, IntoRawFd, OwnedFd},
    time::Duration,
};
pub const BUS_NAME: &str = "org.SGLogin.SeatPowerd";
pub const OBJECT_PATH: &str = "/org/SGLogin/SeatPowerd";
pub const OBSERVER: &str = "org.SGLogin.SeatPowerd.Observer";
pub const ACCESS: &str = "org.SGLogin.SeatPowerd.Access";
pub const SYSTEM: &str = "org.SGLogin.SeatPowerd.System";
pub const SYSTEM_PATH: &str = "/org/SGLogin/SeatPowerd/System";
pub type Result<T> = std::result::Result<T, dbus::Error>;
pub fn error(name: &str, text: &str) -> dbus::Error {
    dbus::Error::new_custom(format!("org.SGLogin.SeatPowerd.Error.{name}"), text)
}
// Once OpenService has begun, even an owner-loss error may come from its
// post-response owner verification. Do not expose it as an absence-before-open
// retry hint: the resource may already have been created.
fn access_creation_error(cause: dbus::Error) -> dbus::Error {
    if cause.name() == Some(seat_context::ErrorKind::Busy.name()) {
        return error(
            "Busy",
            "a live power grant already exists or admission is busy",
        );
    }
    error(
        "NotReady",
        &format!("normal access acquisition failed: {cause}"),
    )
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Normal,
    Root,
    Observer,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Suspend,
    PowerOff,
    Reboot,
}
impl Operation {
    pub fn method(self) -> &'static str {
        match self {
            Self::Suspend => "Suspend",
            Self::PowerOff => "PowerOff",
            Self::Reboot => "Reboot",
        }
    }
    pub fn action(self) -> &'static str {
        match self {
            Self::Suspend => "suspend",
            Self::PowerOff => "poweroff",
            Self::Reboot => "reboot",
        }
    }
    fn from_action(action: &str) -> Result<Self> {
        match action {
            "suspend" => Ok(Self::Suspend),
            "poweroff" => Ok(Self::PowerOff),
            "reboot" => Ok(Self::Reboot),
            _ => Err(error("NotReady", "unknown observed action")),
        }
    }
    pub fn category(self) -> u8 {
        if self == Self::Suspend { 1 } else { 2 }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capability {
    Yes,
    No,
    Na,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub preparing_for_sleep: bool,
    pub preparing_for_shutdown: bool,
    pub inhibit_delay_max_usec: u64,
    pub block_inhibited: String,
    pub delay_inhibited: String,
    pub lid_closed: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    ActionStarting(Operation),
    ActionStopped(Operation),
    ButtonPressed(Button),
    Changed,
    BacklightsChanged,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backlight {
    pub id: String,
    pub name: String,
    pub syspath: String,
    pub connector: String,
    pub current: u32,
    pub maximum: u32,
}
pub type BacklightRecord = (String, String, String, String, u32, u32);
/// (what, who, why, mode, original UID, original PID)
pub type InhibitorRecord = (String, String, String, String, u32, u32);

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Inhibitors {
    pub system: Vec<InhibitorRecord>,
    pub access: Vec<InhibitorRecord>,
}
pub const SKIP_INHIBITORS: u64 = 16;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Button {
    Power,
    Sleep,
}
impl Button {
    pub fn name(self) -> &'static str {
        match self {
            Self::Power => "power",
            Self::Sleep => "sleep",
        }
    }
}
pub struct Client {
    connection: Connection,
    owner: String,
    path: String,
    interface: &'static str,
    timeout: Duration,
    creator: u32,
    mode: Mode,
    address: Option<String>,
    service: Option<OwnedFd>,
}
impl Client {
    pub fn system() -> Result<Self> {
        Self::connect(None, Mode::Normal, Duration::from_secs(5))
    }
    pub fn root() -> Result<Self> {
        Self::connect(None, Mode::Root, Duration::from_secs(5))
    }
    pub fn observer() -> Result<Self> {
        Self::connect(None, Mode::Observer, Duration::from_secs(5))
    }
    pub fn for_system(mode: Mode, timeout: Duration) -> Result<Self> {
        Self::connect(None, mode, timeout)
    }
    pub fn for_address(address: &str, mode: Mode, timeout: Duration) -> Result<Self> {
        Self::connect(Some(address), mode, timeout)
    }
    fn connect(address: Option<&str>, mode: Mode, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() || timeout > Duration::from_secs(300) {
            return Err(error("InvalidArgument", "invalid timeout"));
        }
        let mut channel = if let Some(address) = address {
            let mut c = Channel::open_private(address)?;
            c.register()?;
            c
        } else {
            Channel::get_private(BusType::System)?
        };
        channel.set_watch_enabled(true);
        let connection = Connection::from(channel);
        let (owner,): (String,) = bus_call(&connection, timeout, "GetNameOwner", (BUS_NAME,))?;
        if !owner.starts_with(':') {
            return Err(error("NotAuthorized", "owner is not unique"));
        }
        let (uid,): (u32,) = bus_call(&connection, timeout, "GetConnectionUnixUser", (&owner,))?;
        if uid != 0 {
            return Err(error("NotAuthorized", "daemon must be root-owned"));
        }
        // Subscribe before registration/query: preparation may start at any instant.
        for rule in [
            format!("type='signal',sender='{owner}',path='{OBJECT_PATH}'"),
            format!(
                "type='signal',sender='org.freedesktop.DBus',interface='org.freedesktop.DBus',member='NameOwnerChanged',arg0='{BUS_NAME}'"
            ),
        ] {
            bus_call::<_, ()>(&connection, timeout, "AddMatch", (rule,))?;
        }
        let (service, path, interface) = if mode == Mode::Normal {
            let authority = seat_context::authority_from_environment()
                .map_err(|e| error("NotAuthorized", &e.to_string()))?;
            let context = if let Some(address) = address {
                seat_context::Client::for_address(address, timeout)?
            } else {
                seat_context::Client::system_with_timeout(timeout)?
            };
            let service = context
                .open_service("seat-powerd", &[], authority.as_fd())
                .map_err(access_creation_error)?;
            (Some(service), OBJECT_PATH.into(), ACCESS)
        } else if mode == Mode::Root {
            (None, SYSTEM_PATH.into(), SYSTEM)
        } else {
            (None, OBJECT_PATH.into(), OBSERVER)
        };
        Ok(Self {
            connection,
            owner,
            path,
            interface,
            timeout,
            creator: std::process::id(),
            mode,
            address: address.map(str::to_owned),
            service,
        })
    }
    fn affine(&self) -> Result<()> {
        if self.creator != std::process::id() {
            Err(error("NotAuthorized", "client used after fork"))
        } else {
            Ok(())
        }
    }
    fn call_at<A: AppendAll, R: ReadAll>(
        &self,
        path: &str,
        interface: &str,
        method: &str,
        args: A,
    ) -> Result<R> {
        self.affine()?;
        let (owner,): (String,) =
            bus_call(&self.connection, self.timeout, "GetNameOwner", (BUS_NAME,))?;
        if owner != self.owner {
            return Err(error("NotReady", "daemon replaced; explicitly reconnect"));
        }
        let mut m = Message::new_method_call(&self.owner, path, interface, method)
            .map_err(|e| error("InvalidArgument", &e))?;
        m.set_auto_start(false);
        m.append_all(args);
        self.connection
            .send_with_reply_and_block(m, self.timeout)?
            .read_all()
    }
    fn call<A: AppendAll, R: ReadAll>(&self, method: &str, args: A) -> Result<R> {
        if self.mode == Mode::Normal && self.service.is_none() {
            return Err(error(
                "NotReady",
                "power grant not held; explicitly reconnect",
            ));
        }
        self.call_at(&self.path, self.interface, method, args)
    }
    pub fn reconnect(&mut self) -> Result<()> {
        self.affine()?;
        // Normal access permits one grant per exact process. Release our old
        // grant before acquisition, even when reconnecting to the same owner.
        drop(self.service.take());
        let replacement = Self::connect(self.address.as_deref(), self.mode, self.timeout)?;
        *self = replacement;
        Ok(())
    }
    pub fn capability(&self, operation: Operation) -> Result<Capability> {
        let method = format!("Can{}", operation.method());
        let (v,): (String,) = self.call(&method, ())?;
        match v.as_str() {
            "yes" => Ok(Capability::Yes),
            "no" => Ok(Capability::No),
            "na" => Ok(Capability::Na),
            _ => Err(error("NotReady", "invalid capability reply")),
        }
    }
    pub fn request(&self, operation: Operation) -> Result<()> {
        if self.mode == Mode::Observer {
            return Err(error("NotAuthorized", "observer cannot request effects"));
        }
        self.call(operation.method(), ())
    }
    pub fn power_off_with_flags(&self, flags: u64) -> Result<()> {
        if self.mode != Mode::Root {
            return Err(error("NotAuthorized", "System route required"));
        }
        if flags & !SKIP_INHIBITORS != 0 {
            return Err(error("InvalidArgument", "unsupported poweroff flags"));
        }
        self.call("PowerOffWithFlags", (flags,))
    }
    pub fn inhibit(&self, what: &str, who: &str, why: &str, mode: &str) -> Result<OwnedFd> {
        if self.mode == Mode::Observer {
            return Err(error("NotAuthorized", "observer cannot inhibit"));
        }
        let (fd,): (dbus::arg::OwnedFd,) = self.call("Inhibit", (what, who, why, mode))?;
        let owned = unsafe { OwnedFd::from_raw_fd(fd.into_raw_fd()) };
        // D-Bus reception is CLOEXEC, but make this contract explicit.
        use std::os::fd::AsRawFd;
        if unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(error("NotReady", "inhibitor CLOEXEC failed"));
        }
        Ok(owned)
    }
    pub fn list_inhibitors(&self) -> Result<Inhibitors> {
        if self.mode != Mode::Root {
            return Err(error("NotAuthorized", "System route required"));
        }
        let (system, access): (Vec<InhibitorRecord>, Vec<InhibitorRecord>) =
            self.call("ListInhibitors", ())?;
        if system.len() + access.len() > 4096 {
            Err(error("LimitExceeded", "oversized inhibitors"))
        } else {
            Ok(Inhibitors { system, access })
        }
    }
    pub fn snapshot(&self) -> Result<Snapshot> {
        let (p,): (PropMap,) = self.call_at(
            OBJECT_PATH,
            "org.freedesktop.DBus.Properties",
            "GetAll",
            (OBSERVER,),
        )?;
        let number = |name: &str| {
            p.get(name)
                .and_then(|v| v.0.as_u64())
                .ok_or_else(|| error("NotReady", "missing observer property"))
        };
        let string = |name: &str| {
            p.get(name)
                .and_then(|v| v.0.as_str())
                .map(str::to_owned)
                .ok_or_else(|| error("NotReady", "missing observer property"))
        };
        let lid = p
            .get("LidClosed")
            .and_then(|v| v.0.as_i64())
            .ok_or_else(|| error("NotReady", "missing lid observation"))?;
        Ok(Snapshot {
            preparing_for_sleep: number("PreparingForSleep")? != 0,
            preparing_for_shutdown: number("PreparingForShutdown")? != 0,
            inhibit_delay_max_usec: number("InhibitDelayMaxUSec")?,
            block_inhibited: string("BlockInhibited")?,
            delay_inhibited: string("DelayInhibited")?,
            lid_closed: match lid {
                -1 => None,
                0 => Some(false),
                1 => Some(true),
                _ => return Err(error("NotReady", "invalid lid observation")),
            },
        })
    }
    pub fn list_backlights(&self) -> Result<Vec<Backlight>> {
        let (records,): (Vec<BacklightRecord>,) = self.call("ListBacklights", ())?;
        if records.len() > 256 {
            return Err(error("LimitExceeded", "oversized backlight list"));
        }
        Ok(records
            .into_iter()
            .map(
                |(id, name, syspath, connector, current, maximum)| Backlight {
                    id,
                    name,
                    syspath,
                    connector,
                    current,
                    maximum,
                },
            )
            .collect())
    }
    pub fn get_brightness(&self, id: &str) -> Result<(u32, u32)> {
        self.call("GetBrightness", (id,))
    }
    pub fn set_brightness(&self, id: &str, value: u32) -> Result<u32> {
        let (actual,) = self.call("SetBrightness", (id, value))?;
        Ok(actual)
    }
    pub fn poll_fd(&self) -> Result<i32> {
        self.affine()?;
        Ok(self.connection.channel().watch().fd)
    }
    pub fn poll_events(&self) -> Result<i16> {
        self.affine()?;
        let w = self.connection.channel().watch();
        Ok(if w.read { libc::POLLIN } else { 0 } | if w.write { libc::POLLOUT } else { 0 })
    }
    pub fn dispatch(&self) -> Result<Vec<Event>> {
        self.affine()?;
        let c = self.connection.channel();
        c.read_write(Some(Duration::ZERO))
            .map_err(|_| error("NotReady", "bus disconnected"))?;
        let mut events = Vec::new();
        for _ in 0..128 {
            let Some(m) = c.pop_message() else { break };
            if m.sender().as_deref() == Some(self.owner.as_str())
                && m.path().as_deref() == Some(OBJECT_PATH)
            {
                match (m.interface().as_deref(), m.member().as_deref()) {
                    (Some(OBSERVER), Some("ActionStarting")) => {
                        events.push(Event::ActionStarting(Operation::from_action(m.read1()?)?))
                    }
                    (Some(OBSERVER), Some("ActionStopped")) => {
                        events.push(Event::ActionStopped(Operation::from_action(m.read1()?)?))
                    }
                    (Some(OBSERVER), Some("ButtonPressed")) => {
                        events.push(Event::ButtonPressed(match m.read1::<&str>()? {
                            "power" => Button::Power,
                            "sleep" => Button::Sleep,
                            _ => return Err(error("NotReady", "unknown observed button")),
                        }))
                    }
                    (Some(OBSERVER), Some("BacklightsChanged")) => {
                        events.push(Event::BacklightsChanged)
                    }
                    (Some("org.freedesktop.DBus.Properties"), Some("PropertiesChanged")) => {
                        events.push(Event::Changed)
                    }
                    _ => {}
                }
            } else if m.sender().as_deref() == Some("org.freedesktop.DBus")
                && m.member().as_deref() == Some("NameOwnerChanged")
            {
                let (name, _, owner): (String, String, String) = m.read3()?;
                if name == BUS_NAME && owner != self.owner {
                    return Err(error("NotReady", "daemon owner changed"));
                }
            }
        }
        Ok(events)
    }
}
fn bus_call<A: AppendAll, R: ReadAll>(
    c: &Connection,
    t: Duration,
    method: &str,
    args: A,
) -> Result<R> {
    let mut m = Message::new_method_call(
        "org.freedesktop.DBus",
        "/org/freedesktop/DBus",
        "org.freedesktop.DBus",
        method,
    )
    .unwrap();
    m.set_auto_start(false);
    m.append_all(args);
    c.send_with_reply_and_block(m, t)?.read_all()
}
#[cfg(test)]
mod creation_tests {
    #[test]
    fn owner_loss_during_open_is_not_absence_before_open() {
        let error = super::access_creation_error(dbus::Error::new_custom(
            "org.freedesktop.DBus.Error.NameHasNoOwner",
            "owner lost after response",
        ));
        assert_eq!(error.name(), Some("org.SGLogin.SeatPowerd.Error.NotReady"));
        assert!(error.to_string().contains("owner lost after response"));
    }
}
