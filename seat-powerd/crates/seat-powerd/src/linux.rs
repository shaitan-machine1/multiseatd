// SPDX-License-Identifier: GPL-3.0-only
use seat_power::Operation;
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SleepMode {
    KernelDefault,
    S2idle,
    Deep,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Resumed,
    InitHandoff,
}
pub trait Effects: Send + Sync + 'static {
    fn supported(&self, operation: Operation) -> io::Result<bool>;
    fn execute(&self, operation: Operation) -> io::Result<Outcome>;
}
/// Fixed orderly adapter; no request-selected argv, shell, forced syscall or hooks.
/// s6-linux-init uses the supervised shutdown procedure, not `reboot -f`.
pub struct Linux {
    power: PathBuf,
    mode: SleepMode,
    adapter: PathBuf,
    fixture: bool,
}
impl Linux {
    pub fn system(mode: SleepMode) -> Self {
        Self {
            power: "/sys/power".into(),
            mode,
            adapter: "/usr/bin/s6-linux-init-shutdown".into(),
            fixture: false,
        }
    }
    /// Explicit disposable fixture: effects only append to recording file. Kernel
    /// interfaces are ordinary files rooted here, NEVER the host's /sys/power.
    pub fn fixture(root: &Path, mode: SleepMode) -> io::Result<Self> {
        let root = fs::canonicalize(root)?;
        if root == Path::new("/") || root.starts_with("/sys") {
            return Err(io::Error::other("unsafe fixture root"));
        }
        Ok(Self {
            power: root.join("power"),
            mode,
            adapter: root.join("effects"),
            fixture: true,
        })
    }
    fn read(&self, name: &str) -> io::Result<String> {
        let mut s = String::new();
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(self.power.join(name))?
            .take(4097)
            .read_to_string(&mut s)?;
        if s.len() > 4096 {
            return Err(io::Error::other("oversized kernel attribute"));
        }
        Ok(s)
    }
    fn write(&self, name: &str, value: &str) -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(self.fixture)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(self.power.join(name))?;
        f.write_all(value.as_bytes())
    }
    fn adapter_ready(&self) -> io::Result<bool> {
        if self.fixture {
            return Ok(true);
        }
        let metadata = match fs::symlink_metadata(&self.adapter) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        seat_control::server::root_directory(self.adapter.parent().unwrap())?;
        if !metadata.is_file()
            || metadata.uid() != 0
            || metadata.mode() & 0o022 != 0
            || metadata.mode() & 0o111 == 0
        {
            return Err(io::Error::other("unsafe fixed init adapter"));
        }
        // The selected adapter is only meaningful for the verified s6 init.
        let init = fs::canonicalize("/sbin/init")?;
        if init != Path::new("/usr/bin/s6-init") {
            return Err(io::Error::other("fixed adapter requires /usr/bin/s6-init"));
        }
        Ok(true)
    }
    fn sleep_supported(&self) -> io::Result<bool> {
        if !self.read("state")?.split_whitespace().any(|s| s == "mem") {
            return Ok(false);
        }
        if self.mode != SleepMode::KernelDefault {
            let wanted = if self.mode == SleepMode::Deep {
                "deep"
            } else {
                "s2idle"
            };
            if !self
                .read("mem_sleep")?
                .split_whitespace()
                .any(|s| s.trim_matches(['[', ']']) == wanted)
            {
                return Ok(false);
            }
        }
        let count = self.read("wakeup_count")?;
        count
            .trim()
            .parse::<u64>()
            .map_err(|_| io::Error::other("invalid wakeup_count"))?;
        Ok(true)
    }
}
impl Effects for Linux {
    fn supported(&self, operation: Operation) -> io::Result<bool> {
        if operation == Operation::Suspend {
            self.sleep_supported()
        } else {
            self.adapter_ready()
        }
    }
    fn execute(&self, operation: Operation) -> io::Result<Outcome> {
        if !self.supported(operation)? {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "operation not supported",
            ));
        }
        if self.fixture {
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(&self.adapter)?;
            writeln!(f, "{}", operation.method())?;
        }
        if operation == Operation::Suspend {
            if self.mode != SleepMode::KernelDefault {
                self.write(
                    "mem_sleep",
                    if self.mode == SleepMode::Deep {
                        "deep"
                    } else {
                        "s2idle"
                    },
                )?;
            }
            let count = self.read("wakeup_count")?;
            count
                .trim()
                .parse::<u64>()
                .map_err(|_| io::Error::other("invalid wakeup_count"))?;
            // One attempt only. EBUSY/EINVAL after wakeup activity is a real failure;
            // never loop or kill a kernel write that is suspended until resume.
            self.write("wakeup_count", count.trim())?;
            self.write("state", "mem")?;
            Ok(Outcome::Resumed)
        } else if self.fixture {
            Ok(Outcome::InitHandoff)
        } else {
            self.adapter_ready()?;
            let flag = if operation == Operation::PowerOff {
                "-p"
            } else {
                "-r"
            };
            let status = Command::new(&self.adapter)
                .args([flag, "now"])
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("LANG", "C")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()?;
            if !status.success() {
                return Err(io::Error::other(format!(
                    "orderly init adapter exited {status}"
                )));
            }
            Ok(Outcome::InitHandoff)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixtures_only_probe_and_execute() {
        let d = tempfile::tempdir().unwrap();
        fs::create_dir(d.path().join("power")).unwrap();
        for (n, v) in [
            ("state", "freeze mem disk"),
            ("mem_sleep", "[s2idle] deep"),
            ("wakeup_count", "42"),
        ] {
            fs::write(d.path().join("power").join(n), v).unwrap();
        }
        let backend = Linux::fixture(d.path(), SleepMode::Deep).unwrap();
        assert!(backend.supported(Operation::Suspend).unwrap());
        assert_eq!(
            backend.execute(Operation::Suspend).unwrap(),
            Outcome::Resumed
        );
        assert_eq!(
            fs::read_to_string(d.path().join("power/mem_sleep")).unwrap(),
            "deep"
        );
        assert_eq!(
            fs::read_to_string(d.path().join("effects")).unwrap(),
            "Suspend\n"
        );
        fs::write(d.path().join("power/state"), "freeze").unwrap();
        assert!(!backend.supported(Operation::Suspend).unwrap());
        assert!(backend.execute(Operation::Suspend).is_err());
    }
    #[test]
    fn invalid_count_is_error_not_unsupported() {
        let d = tempfile::tempdir().unwrap();
        fs::create_dir(d.path().join("power")).unwrap();
        fs::write(d.path().join("power/state"), "mem").unwrap();
        fs::write(d.path().join("power/wakeup_count"), "bad").unwrap();
        let b = Linux::fixture(d.path(), SleepMode::KernelDefault).unwrap();
        assert!(b.supported(Operation::Suspend).is_err());
    }
}
