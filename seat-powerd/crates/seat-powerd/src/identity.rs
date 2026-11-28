// SPDX-License-Identifier: GPL-3.0-only
//! Same-host Linux process-instance fingerprints; unsupported PID namespaces
//! fail closed. A numeric PID alone is never authorization.
use seat_control::Requester;
use std::{
    fs, io,
    os::{
        fd::{AsFd, AsRawFd, FromRawFd, OwnedFd},
        unix::fs::MetadataExt,
    },
};
#[derive(Debug)]
pub struct Identity {
    fd: OwnedFd,
    pub requester: Requester,
}
fn start(pid: u32) -> io::Result<u64> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    text.rsplit_once(')')
        .and_then(|(_, tail)| tail.split_whitespace().nth(19))
        .and_then(|s| s.parse().ok())
        .filter(|n| *n > 0)
        .ok_or_else(|| io::Error::other("malformed start time"))
}
fn namespace(pid: u32) -> io::Result<()> {
    let a = fs::metadata("/proc/self/ns/pid")?;
    let b = fs::metadata(format!("/proc/{pid}/ns/pid"))?;
    if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
        return Err(io::Error::other("PID namespace translation unsupported"));
    }
    Ok(())
}
impl Identity {
    pub fn from_bus_fd(fd: OwnedFd) -> io::Result<Self> {
        let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", fd.as_raw_fd()))?;
        let pid = info
            .lines()
            .find_map(|s| s.strip_prefix("Pid:\t"))
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|p| *p > 0 && *p <= i32::MAX as u32)
            .ok_or_else(|| io::Error::other("invalid ProcessFD"))?;
        namespace(pid)?;
        let this = Self {
            fd,
            requester: Requester {
                pid,
                start_time: start(pid)?,
            },
        };
        if !this.alive()? {
            return Err(io::Error::other("process exited"));
        }
        Ok(this)
    }
    pub fn forwarded(requester: Requester) -> io::Result<Self> {
        if requester.pid == 0 || requester.pid > i32::MAX as u32 || requester.start_time == 0 {
            return Err(io::Error::other("invalid fingerprint"));
        }
        namespace(requester.pid)?;
        if start(requester.pid)? != requester.start_time {
            return Err(io::Error::other("requester reused/exited"));
        }
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, requester.pid, 0) as i32 };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let this = Self::from_bus_fd(unsafe { OwnedFd::from_raw_fd(fd) })?;
        if this.requester != requester {
            return Err(io::Error::other("requester changed during pin"));
        }
        Ok(this)
    }
    pub fn alive(&self) -> io::Result<bool> {
        let mut p = libc::pollfd {
            fd: self.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            if unsafe { libc::poll(&mut p, 1, 0) } >= 0 {
                break;
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
        if p.revents & (libc::POLLERR | libc::POLLNVAL) != 0 {
            return Err(io::Error::other("invalid pidfd"));
        }
        Ok(p.revents & (libc::POLLHUP | libc::POLLIN) == 0)
    }
    pub fn matches(&self, other: &Self) -> io::Result<bool> {
        Ok(self.requester == other.requester && self.alive()? && other.alive()?)
    }
    pub fn duplicate(&self) -> io::Result<Self> {
        Self::from_bus_fd(self.fd.as_fd().try_clone_to_owned()?)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_and_stale_fingerprint() {
        let r = Requester {
            pid: std::process::id(),
            start_time: start(std::process::id()).unwrap(),
        };
        let a = Identity::forwarded(r).unwrap();
        assert!(a.matches(&a.duplicate().unwrap()).unwrap());
        assert!(
            Identity::forwarded(Requester {
                start_time: r.start_time + 1,
                ..r
            })
            .is_err()
        );
        let pipe = std::os::unix::net::UnixStream::pair().unwrap();
        assert!(Identity::from_bus_fd(pipe.0.into()).is_err());
    }
}
