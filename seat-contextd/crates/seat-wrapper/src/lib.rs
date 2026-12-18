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

pub fn exec(command: &[OsString]) -> io::Error {
    let error = std::process::Command::new(&command[0])
        .args(&command[1..])
        .exec();
    io::Error::other(format!("exec {}: {error}", command[0].to_string_lossy()))
}
