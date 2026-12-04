//! Canonical all-seat public facts. Identifiers never confer authority.
use crate::ContextId;
use dbus::{
    Signature,
    arg::{Append, Arg, ArgType, Get, Iter, IterAppend},
};
use std::fmt;

pub const BUS_NAME: &str = "org.SGLogin.SeatContextd";
pub const OBJECT_PATH: &str = "/org/SGLogin/SeatContextd";
pub const INTERFACE_NAME: &str = "org.SGLogin.SeatContextd.Manager";
pub const AUTHORITY_ENV: &str = "SEAT_CONTEXTD_AUTHORITY_FD";
pub const DEFAULT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
pub const INTROSPECTION: &str = include_str!("../dbus/org.SGLogin.SeatContextd.Manager.xml");
pub const MAX_CONTEXTS: usize = 4096;
pub const MAX_PAYLOAD: usize = 4096;

pub fn validate_seat(seat: &str) -> Result<(), InvalidSeat> {
    if seat.starts_with("seat") && seat.len() <= 255 && !seat.chars().any(char::is_control) {
        Ok(())
    } else {
        Err(InvalidSeat)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidSeat;
impl fmt::Display for InvalidSeat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("expected a seat-prefixed name of at most 255 UTF-8 bytes")
    }
}
impl std::error::Error for InvalidSeat {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContextInfo {
    pub id: ContextId,
    pub seat: String,
    pub vt: u32,
    pub master_pid: u32,
    pub master_start_time: u64,
    pub active: bool,
    pub foreground: bool,
    pub effective: bool,
}
type ContextWire = (String, String, u32, u32, u64, bool, bool, bool);
impl Arg for ContextInfo {
    const ARG_TYPE: ArgType = ArgType::Struct;
    fn signature() -> Signature<'static> {
        ContextWire::signature()
    }
}
impl Append for ContextInfo {
    fn append_by_ref(&self, iter: &mut IterAppend<'_>) {
        (
            self.id.to_string(),
            &self.seat,
            self.vt,
            self.master_pid,
            self.master_start_time,
            self.active,
            self.foreground,
            self.effective,
        )
            .append_by_ref(iter);
    }
}
impl<'a> Get<'a> for ContextInfo {
    fn get(iter: &mut Iter<'a>) -> Option<Self> {
        let (id, seat, vt, master_pid, master_start_time, active, foreground, effective) =
            ContextWire::get(iter)?;
        if validate_seat(&seat).is_err()
            || vt > 63
            || master_pid == 0
            || master_pid > i32::MAX as u32
            || master_start_time == 0
            || (vt == 0 && foreground)
            || (effective && !active)
        {
            return None;
        }
        Some(Self {
            id: id.parse().ok()?,
            seat,
            vt,
            master_pid,
            master_start_time,
            active,
            foreground,
            effective,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    InvalidArgument,
    NotAuthorized,
    NotFound,
    AmbiguousContext,
    NotReady,
    Busy,
    LimitExceeded,
    Pending,
    Stopping,
    DeviceRemovalFailed,
    DeviceAdditionFailed,
    VTActivationFailed,
    CriticalFailure,
    Unsupported,
}
impl ErrorKind {
    pub const ALL: [Self; 14] = [
        Self::InvalidArgument,
        Self::NotAuthorized,
        Self::NotFound,
        Self::AmbiguousContext,
        Self::NotReady,
        Self::Busy,
        Self::LimitExceeded,
        Self::Pending,
        Self::Stopping,
        Self::DeviceRemovalFailed,
        Self::DeviceAdditionFailed,
        Self::VTActivationFailed,
        Self::CriticalFailure,
        Self::Unsupported,
    ];
    pub const fn name(self) -> &'static str {
        match self {
            Self::InvalidArgument => "org.SGLogin.SeatContextd.Error.InvalidArgument",
            Self::NotAuthorized => "org.SGLogin.SeatContextd.Error.NotAuthorized",
            Self::NotFound => "org.SGLogin.SeatContextd.Error.NotFound",
            Self::AmbiguousContext => "org.SGLogin.SeatContextd.Error.AmbiguousContext",
            Self::NotReady => "org.SGLogin.SeatContextd.Error.NotReady",
            Self::Busy => "org.SGLogin.SeatContextd.Error.Busy",
            Self::LimitExceeded => "org.SGLogin.SeatContextd.Error.LimitExceeded",
            Self::Pending => "org.SGLogin.SeatContextd.Error.Pending",
            Self::Stopping => "org.SGLogin.SeatContextd.Error.Stopping",
            Self::DeviceRemovalFailed => "org.SGLogin.SeatContextd.Error.DeviceRemovalFailed",
            Self::DeviceAdditionFailed => "org.SGLogin.SeatContextd.Error.DeviceAdditionFailed",
            Self::VTActivationFailed => "org.SGLogin.SeatContextd.Error.VTActivationFailed",
            Self::CriticalFailure => "org.SGLogin.SeatContextd.Error.CriticalFailure",
            Self::Unsupported => "org.SGLogin.SeatContextd.Error.Unsupported",
        }
    }
    pub fn error(self, text: &str) -> dbus::Error {
        dbus::Error::new_custom(self.name(), text)
    }
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn facts_are_public_metadata_without_resource_inventory() {
        assert_eq!(ContextInfo::signature().to_string(), "(ssuutbbb)");
        let facts = ContextInfo {
            id: ContextId::generate(),
            seat: "seat/empty".into(),
            vt: 0,
            master_pid: 42,
            master_start_time: 1,
            active: true,
            foreground: false,
            effective: true,
        };
        let msg = dbus::Message::new_signal(OBJECT_PATH, INTERFACE_NAME, "Fixture")
            .unwrap()
            .append1(facts.clone());
        assert_eq!(msg.read1::<ContextInfo>().unwrap(), facts);
        assert!(!INTROSPECTION.contains("AddAclGrant"));
        assert!(!INTROSPECTION.contains("connection_id"));
        assert!(INTROSPECTION.contains("name=\"seats_and_has_vt\" type=\"a(sb)\""));
        assert!(INTROSPECTION.contains("name=\"service_fd\" type=\"h\" direction=\"out\""));
        assert_eq!(INTROSPECTION.matches("<method name=").count(), 11);
    }
    #[test]
    fn prefix_validation_does_not_assume_hardware_or_filesystem_names() {
        for seat in ["seat", "seat0", "seat/unknown", "seat.空"] {
            assert!(validate_seat(seat).is_ok());
        }
        for seat in ["", "other", "seat\0", "seat\n"] {
            assert!(validate_seat(seat).is_err());
        }
        assert!(validate_seat(&"seat".repeat(65)).is_err());
    }
}
