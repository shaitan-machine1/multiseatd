use seat_control::server::{Client, deadline, root_directory};
use std::{
    fs::File,
    io,
    os::fd::{FromRawFd, RawFd},
    path::Path,
    time::{Duration, Instant},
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

pub async fn wait_for_listeners(directory: &Path, until: Instant) -> io::Result<()> {
    root_directory(directory)?;
    let mut services = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        if services.len() == 128 {
            return Err(io::Error::other("too many control socket manifests"));
        }
        let name = entry?
            .file_name()
            .into_string()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 manifest name"))?;
        let client = Client::from_manifest(directory, &name)
            .map_err(|error| io::Error::new(error.kind(), format!("manifest {name}: {error}")))?;
        services.push((name, client));
    }
    services.sort_by(|a, b| a.0.cmp(&b.0));
    // Probe each listener successfully only once. In particular, don't fill a
    // provider's backlog with repeated probes while a different provider starts.
    for (name, client) in services {
        loop {
            let probe_until = until.min(Instant::now() + Duration::from_millis(100));
            let error = match deadline(probe_until, client.probe_listener()).await {
                Ok(()) => break,
                Err(error) => error,
            };
            if !matches!(
                error.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
            ) {
                return Err(io::Error::new(
                    error.kind(),
                    format!("control socket for {name}: {error}"),
                ));
            }
            if Instant::now() >= until {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("control socket startup deadline ({name}): {error}"),
                ));
            }
            async_io::Timer::at(until.min(Instant::now() + Duration::from_millis(50))).await;
        }
    }
    Ok(())
}
