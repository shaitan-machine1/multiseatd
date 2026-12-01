// SPDX-License-Identifier: GPL-3.0-only
//! Thin C ABI. Pointer validity is the caller's responsibility; no Rust unwind
//! crosses C. Lists/strings must be freed by their matching library functions.
#![allow(clippy::missing_safety_doc)] // Complete pointer contracts are in seat-power.h.
use power_core::{Button, Capability, Client, Event, Mode, Operation};
use std::{
    cell::Cell,
    ffi::{CStr, CString, c_char, c_void},
    os::fd::IntoRawFd,
    ptr,
    time::Duration,
};
#[repr(C)]
pub struct SeatPowerClient {
    client: Client,
    error: CString,
    mode: Mode,
}
thread_local! {
    static CONNECT_RETRYABLE: Cell<bool> = const { Cell::new(false) };
}
fn connect_error(mode: Mode, name: Option<&str>, message: String) -> String {
    // Only broker-reported absence is known to precede normal access creation.
    // In particular NoReply, timeout, malformed replies and control failures are
    // ambiguous: callers must not open unbounded unnamed replacement accesses.
    let retryable = mode != Mode::Normal
        || matches!(
            name,
            Some(
                "org.freedesktop.DBus.Error.NameHasNoOwner"
                    | "org.freedesktop.DBus.Error.ServiceUnknown"
            )
        );
    CONNECT_RETRYABLE.set(retryable);
    message
}
#[unsafe(no_mangle)]
pub extern "C" fn seat_power_last_connect_retryable() -> i32 {
    i32::from(CONNECT_RETRYABLE.get())
}
#[repr(C)]
pub struct Snapshot {
    sleep: i32,
    shutdown: i32,
    max_usec: u64,
    block: u32,
    delay: u32,
    lid: i32,
}
#[repr(C)]
pub struct Backlight {
    id: *mut c_char,
    name: *mut c_char,
    syspath: *mut c_char,
    connector: *mut c_char,
    current: u32,
    maximum: u32,
}
fn string(s: impl ToString) -> CString {
    CString::new(s.to_string().replace('\0', "?")).unwrap()
}
unsafe fn text<'a>(s: *const c_char) -> Result<&'a str, String> {
    if s.is_null() {
        Err("null string".into())
    } else {
        unsafe { CStr::from_ptr(s) }
            .to_str()
            .map_err(|e| e.to_string())
    }
}
fn operation(n: i32) -> Result<Operation, String> {
    match n {
        0 => Ok(Operation::Suspend),
        1 => Ok(Operation::PowerOff),
        2 => Ok(Operation::Reboot),
        _ => Err("invalid operation".into()),
    }
}
unsafe fn run(p: *mut SeatPowerClient, f: impl FnOnce(&mut Client) -> Result<(), String>) -> i32 {
    if p.is_null() {
        return -1;
    }
    let p = unsafe { &mut *p };
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut p.client))) {
        Ok(Ok(())) => {
            p.error = string("");
            0
        }
        Ok(Err(e)) => {
            p.error = string(e);
            -1
        }
        Err(_) => {
            p.error = string("internal SDK panic");
            -1
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_client_new(
    mode: i32,
    address: *const c_char,
    timeout_ms: u32,
    out: *mut *mut SeatPowerClient,
    error: *mut *mut c_char,
) -> i32 {
    CONNECT_RETRYABLE.set(false);
    if !error.is_null() {
        unsafe {
            *error = ptr::null_mut();
        }
    }
    if out.is_null() {
        return -1;
    }
    unsafe {
        *out = ptr::null_mut();
    }
    let result = std::panic::catch_unwind(|| -> Result<(Client, Mode), String> {
        let mode = match mode {
            0 => Mode::Normal,
            1 => Mode::Root,
            2 => Mode::Observer,
            _ => return Err("invalid mode".into()),
        };
        if timeout_ms == 0 || timeout_ms > 300000 {
            return Err("invalid timeout".into());
        }
        let result = if address.is_null() {
            Client::for_system(mode, Duration::from_millis(timeout_ms.into()))
        } else {
            Client::for_address(
                unsafe { text(address) }?,
                mode,
                Duration::from_millis(timeout_ms.into()),
            )
        };
        result
            .map(|client| (client, mode))
            .map_err(|e| connect_error(mode, e.name(), e.to_string()))
    });
    match result {
        Ok(Ok((client, mode))) => {
            unsafe {
                *out = Box::into_raw(Box::new(SeatPowerClient {
                    client,
                    error: string(""),
                    mode,
                }));
            }
            0
        }
        other => {
            if !error.is_null() {
                let e = match other {
                    Ok(Err(e)) => e,
                    _ => "internal SDK panic".into(),
                };
                unsafe {
                    *error = string(e).into_raw();
                }
            }
            -1
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_client_free(p: *mut SeatPowerClient) {
    if !p.is_null() {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(p))
        }));
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_string_free(s: *mut c_char) {
    if !s.is_null() {
        unsafe {
            drop(CString::from_raw(s));
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_last_error(p: *const SeatPowerClient) -> *const c_char {
    if p.is_null() {
        c"null client".as_ptr()
    } else {
        unsafe { (*p).error.as_ptr() }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_reconnect(p: *mut SeatPowerClient) -> i32 {
    CONNECT_RETRYABLE.set(false);
    if p.is_null() {
        return -1;
    }
    let mode = unsafe { (*p).mode };
    unsafe {
        run(p, |c| {
            c.reconnect()
                .map_err(|e| connect_error(mode, e.name(), e.to_string()))
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_capability_get(
    p: *mut SeatPowerClient,
    op: i32,
    out: *mut i32,
) -> i32 {
    unsafe {
        run(p, |c| {
            if out.is_null() {
                return Err("null output".into());
            }
            *out = match c.capability(operation(op)?).map_err(|e| e.to_string())? {
                Capability::Yes => 2,
                Capability::No => 1,
                Capability::Na => 0,
            };
            Ok(())
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_request(p: *mut SeatPowerClient, op: i32) -> i32 {
    unsafe { run(p, |c| c.request(operation(op)?).map_err(|e| e.to_string())) }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_power_off_with_flags(
    p: *mut SeatPowerClient,
    flags: u64,
) -> i32 {
    unsafe {
        run(p, |c| {
            c.power_off_with_flags(flags).map_err(|e| e.to_string())
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_inhibit(
    p: *mut SeatPowerClient,
    what: *const c_char,
    who: *const c_char,
    why: *const c_char,
    mode: *const c_char,
    out: *mut i32,
) -> i32 {
    if !out.is_null() {
        unsafe {
            *out = -1;
        }
    }
    unsafe {
        run(p, |c| {
            if out.is_null() {
                return Err("null output".into());
            }
            *out = c
                .inhibit(text(what)?, text(who)?, text(why)?, text(mode)?)
                .map_err(|e| e.to_string())?
                .into_raw_fd();
            Ok(())
        })
    }
}
fn mask(s: &str) -> u32 {
    s.split(':').fold(0, |m, s| {
        m | match s {
            "sleep" => 1,
            "shutdown" => 2,
            _ => 0,
        }
    })
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_snapshot_get(
    p: *mut SeatPowerClient,
    out: *mut Snapshot,
) -> i32 {
    unsafe {
        run(p, |c| {
            if out.is_null() {
                return Err("null output".into());
            }
            let s = c.snapshot().map_err(|e| e.to_string())?;
            *out = Snapshot {
                sleep: s.preparing_for_sleep.into(),
                shutdown: s.preparing_for_shutdown.into(),
                max_usec: s.inhibit_delay_max_usec,
                block: mask(&s.block_inhibited),
                delay: mask(&s.delay_inhibited),
                lid: s.lid_closed.map(i32::from).unwrap_or(-1),
            };
            Ok(())
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_poll_fd(p: *mut SeatPowerClient) -> i32 {
    let mut n = -1;
    let result = unsafe {
        run(p, |c| {
            n = c.poll_fd().map_err(|e| e.to_string())?;
            Ok(())
        })
    };
    if result == 0 { n } else { -1 }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_poll_events(p: *mut SeatPowerClient) -> i32 {
    let mut n = -1;
    let result = unsafe {
        run(p, |c| {
            n = c.poll_events().map_err(|e| e.to_string())?.into();
            Ok(())
        })
    };
    if result == 0 { n } else { -1 }
}
pub type Callback = Option<unsafe extern "C" fn(*mut c_void, i32, i32)>;
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_dispatch(
    p: *mut SeatPowerClient,
    callback: Callback,
    userdata: *mut c_void,
) -> i32 {
    let mut events = Vec::new();
    let status = unsafe {
        run(p, |c| {
            events = c.dispatch().map_err(|e| e.to_string())?;
            Ok(())
        })
    };
    if status != 0 {
        return status;
    }
    // No Rust client borrow crosses an application callback. A consumer may
    // rearm inhibition from the false event without aliasing a mutable handle.
    if let Some(cb) = callback {
        for e in events {
            let op = |op| match op {
                Operation::Suspend => 0,
                Operation::PowerOff => 1,
                Operation::Reboot => 2,
            };
            let (event, value) = match e {
                Event::ActionStarting(action) => (1, op(action)),
                Event::ActionStopped(action) => (2, op(action)),
                Event::Changed => (3, 0),
                Event::BacklightsChanged => (4, 0),
                Event::ButtonPressed(button) => (5, if button == Button::Power { 1 } else { 2 }),
            };
            unsafe {
                cb(userdata, event, value);
            }
        }
    }
    0
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_backlights_list(
    p: *mut SeatPowerClient,
    out: *mut *mut Backlight,
    count: *mut usize,
) -> i32 {
    if !out.is_null() {
        unsafe {
            *out = ptr::null_mut();
        }
    }
    if !count.is_null() {
        unsafe {
            *count = 0;
        }
    }
    unsafe {
        run(p, |c| {
            if out.is_null() || count.is_null() {
                return Err("null output".into());
            }
            let items = c.list_backlights().map_err(|e| e.to_string())?;
            let mut list = items
                .into_iter()
                .map(|b| Backlight {
                    id: string(b.id).into_raw(),
                    name: string(b.name).into_raw(),
                    syspath: string(b.syspath).into_raw(),
                    connector: string(b.connector).into_raw(),
                    current: b.current,
                    maximum: b.maximum,
                })
                .collect::<Vec<_>>()
                .into_boxed_slice();
            *count = list.len();
            *out = list.as_mut_ptr();
            std::mem::forget(list);
            Ok(())
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_backlights_free(items: *mut Backlight, count: usize) {
    if !items.is_null() {
        let list = unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(items, count)) };
        for b in list {
            unsafe {
                seat_power_string_free(b.id);
                seat_power_string_free(b.name);
                seat_power_string_free(b.syspath);
                seat_power_string_free(b.connector);
            }
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_brightness_get(
    p: *mut SeatPowerClient,
    id: *const c_char,
    current: *mut u32,
    max: *mut u32,
) -> i32 {
    unsafe {
        run(p, |c| {
            if current.is_null() || max.is_null() {
                return Err("null output".into());
            }
            let (v, m) = c.get_brightness(text(id)?).map_err(|e| e.to_string())?;
            *current = v;
            *max = m;
            Ok(())
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn seat_power_brightness_set(
    p: *mut SeatPowerClient,
    id: *const c_char,
    value: u32,
    actual: *mut u32,
) -> i32 {
    unsafe {
        run(p, |c| {
            if actual.is_null() {
                return Err("null output".into());
            }
            *actual = c
                .set_brightness(text(id)?, value)
                .map_err(|e| e.to_string())?;
            Ok(())
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_access_creation_is_not_retryable() {
        connect_error(
            Mode::Normal,
            Some("org.freedesktop.DBus.Error.NoReply"),
            "lost reply".into(),
        );
        assert_eq!(seat_power_last_connect_retryable(), 0);
        connect_error(
            Mode::Normal,
            Some("org.SGLogin.SeatContextd.Error.Failed"),
            "control failed".into(),
        );
        assert_eq!(seat_power_last_connect_retryable(), 0);
        connect_error(
            Mode::Normal,
            Some("org.SGLogin.SeatPowerd.Error.NotReady"),
            "owner loss during access acquisition".into(),
        );
        assert_eq!(seat_power_last_connect_retryable(), 0);
        connect_error(
            Mode::Normal,
            Some("org.freedesktop.DBus.Error.NameHasNoOwner"),
            "absent".into(),
        );
        assert_eq!(seat_power_last_connect_retryable(), 1);
        connect_error(
            Mode::Observer,
            Some("org.freedesktop.DBus.Error.NoReply"),
            "read only".into(),
        );
        assert_eq!(seat_power_last_connect_retryable(), 1);
        connect_error(Mode::Root, None, "no access creation".into());
        assert_eq!(seat_power_last_connect_retryable(), 1);
    }
    #[test]
    fn null_and_bad_modes() {
        unsafe {
            assert_eq!(seat_power_poll_fd(ptr::null_mut()), -1);
            seat_power_client_free(ptr::null_mut());
            seat_power_string_free(ptr::null_mut());
            seat_power_backlights_free(ptr::null_mut(), 0);
            let mut p = ptr::null_mut();
            let mut e = ptr::null_mut();
            assert_eq!(
                seat_power_client_new(99, ptr::null(), 1, &mut p, &mut e),
                -1
            );
            assert!(p.is_null());
            assert!(!e.is_null());
            assert_eq!(CStr::from_ptr(e).to_str().unwrap(), "invalid mode");
            seat_power_string_free(e);
        }
    }
}
