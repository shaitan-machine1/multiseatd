use std::{
    fs::File,
    io,
    os::fd::{FromRawFd, RawFd},
};

/// Adopt the explicitly supplied supervisor pipe before opening daemon FDs.
pub fn take_pipe(fd: RawFd) -> io::Result<File> {
    if fd < 3 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ready FD must be at least 3",
        ));
    }
    // SAFETY: these operations only inspect/set the explicitly supplied FD.
    unsafe {
        let mut stat: libc::stat = std::mem::zeroed();
        if libc::fstat(fd, &mut stat) < 0 {
            return Err(io::Error::last_os_error());
        }
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if stat.st_mode & libc::S_IFMT != libc::S_IFIFO || flags & libc::O_ACCMODE != libc::O_WRONLY
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ready FD must be a write-only pipe",
            ));
        }
        if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
            return Err(io::Error::last_os_error());
        }
        // The startup caller transfers ownership; it has not wrapped the FD.
        Ok(File::from_raw_fd(fd))
    }
}
