//! C entrypoints for native C libseat. The Rust API owns the implementation.
use crate::{Client, ErrorKind, authority_from_environment};
use std::{
    cell::RefCell,
    ffi::{CString, c_char},
    os::fd::{AsFd, IntoRawFd},
    panic::{AssertUnwindSafe, catch_unwind},
};
thread_local! { static LAST_ERROR: RefCell<CString> = RefCell::new(CString::new("").unwrap()); }
fn failed(text: String, errno: i32) -> i32 {
    LAST_ERROR.with(|last| *last.borrow_mut() = CString::new(text.replace('\0', "?")).unwrap());
    unsafe {
        *libc::__errno_location() = errno;
    }
    -1
}
fn remote_errno(error: &dbus::Error) -> i32 {
    match error.name().and_then(ErrorKind::from_name) {
        Some(ErrorKind::NotAuthorized) => libc::EACCES,
        Some(ErrorKind::InvalidArgument) => libc::EINVAL,
        Some(ErrorKind::NotFound) => libc::ENOENT,
        Some(ErrorKind::Busy | ErrorKind::Pending) => libc::EBUSY,
        Some(ErrorKind::LimitExceeded) => libc::ENOSPC,
        Some(ErrorKind::Unsupported) => libc::EOPNOTSUPP,
        _ => libc::EIO,
    }
}

/// Last error on this thread, borrowed until the next failed C SDK call.
#[unsafe(no_mangle)]
pub extern "C" fn seat_context_last_error() -> *const c_char {
    LAST_ERROR.with(|last| last.borrow().as_ptr())
}

/// Open this process's seatd connection using retained context authority.
/// Returns an owned CLOEXEC stream descriptor, or -1 with errno and error text.
/// No fallback, environment removal, inherited connection or hidden worker.
#[unsafe(no_mangle)]
pub extern "C" fn seat_context_open_seatd() -> i32 {
    match catch_unwind(AssertUnwindSafe(|| {
        let authority = authority_from_environment()
            .map_err(|e| (e.to_string(), e.raw_os_error().unwrap_or(libc::EACCES)))?;
        let client = Client::system().map_err(|e| (e.to_string(), remote_errno(&e)))?;
        let connection = client
            .open_connection("seat-deviced", authority.as_fd(), &[])
            .map_err(|e| (e.to_string(), remote_errno(&e)))?;
        Ok::<_, (String, i32)>(connection.into_fd().into_raw_fd())
    })) {
        Ok(Ok(fd)) => fd,
        Ok(Err((text, errno))) => failed(text, errno),
        Err(_) => failed("panic in native seat-context SDK".into(), libc::EIO),
    }
}
