//! Shared hygiene for fresh, synchronous, single-threaded exec wrappers.
use seat_context::launch;
use std::{ffi::OsString, io, os::fd::RawFd, os::unix::process::CommandExt};

fn single_threaded() -> io::Result<()> {
    if std::fs::read_dir("/proc/self/task")?.count() != 1 {
        return Err(io::Error::other(
            "seat wrappers require a single-threaded exec worker",
        ));
    }
    Ok(())
}

pub fn prepare() -> io::Result<()> {
    single_threaded()?;
    launch::fill_standard_streams()?;
    launch::check_no_linux_terminal()?;
    // A capability duplicate on stdio cannot safely be passed to the child.
    for fd in 0..=2 {
        if fd_kind(fd)? == libc::S_IFSOCK {
            return Err(io::Error::other("cannot preserve socket standard IO"));
        }
    }
    Ok(())
}

fn fd_kind(fd: RawFd) -> io::Result<libc::mode_t> {
    let mut metadata = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe { libc::fstat(fd, metadata.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { metadata.assume_init() }.st_mode & libc::S_IFMT)
}

/// Preserve only Dinit's writable readiness pipe when explicitly requested.
/// Never allow a socket (including a seat capability duplicate) through this path.
pub fn readiness_pipe(keep: bool) -> io::Result<Option<RawFd>> {
    single_threaded()?;
    if !keep {
        // SAFETY: fresh single-threaded wrapper, before exec.
        unsafe { std::env::remove_var("NOTIFY_FD") };
        return Ok(None);
    }
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid NOTIFY_FD pipe");
    let value = std::env::var("NOTIFY_FD").map_err(|_| invalid())?;
    let fd = value.parse::<RawFd>().map_err(|_| invalid())?;
    if fd <= 2 || fd.to_string() != value || fd_kind(fd)? != libc::S_IFIFO {
        return Err(invalid());
    }
    let status = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if status < 0
        || flags < 0
        || status & libc::O_ACCMODE != libc::O_WRONLY
        || flags & libc::FD_CLOEXEC != 0
    {
        return Err(invalid());
    }
    Ok(Some(fd))
}

/// Clear capabilities and backend overrides, retaining ordinary session metadata.
pub fn clear_seat_environment() -> io::Result<()> {
    single_threaded()?;
    // SAFETY: these wrappers create no threads or asynchronous runtime.
    unsafe {
        for key in [
            "SEAT_CONTEXTD_AUTHORITY_FD",
            "SEATD_FD",
            "SEATD_SOCK",
            "LIBSEAT_BACKEND",
        ] {
            std::env::remove_var(key);
        }
    }
    Ok(())
}

pub fn exec(command: &[OsString]) -> io::Error {
    let error = std::process::Command::new(&command[0])
        .args(&command[1..])
        .exec();
    io::Error::other(format!("exec {}: {error}", command[0].to_string_lossy()))
}
