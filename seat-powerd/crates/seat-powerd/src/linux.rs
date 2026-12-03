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
/// Use the platform's fixed orderly commands, not a shell or forced syscall.
pub struct Linux {
    power: PathBuf,
    mode: SleepMode,
    recording: Option<PathBuf>,
}

fn orderly_command(operation: Operation) -> Option<&'static Path> {
    match operation {
        Operation::PowerOff => Some(Path::new("/usr/bin/poweroff")),
        Operation::Reboot => Some(Path::new("/usr/bin/reboot")),
        Operation::Suspend => None,
    }
}

// Dinit (among others) installs symlink aliases. Check each link and its
// directory, and use the original name at exec: utilities can dispatch on it.
fn orderly_available(mut path: PathBuf) -> io::Result<bool> {
    for _ in 0..16 {
        let dir = path
            .parent()
            .ok_or_else(|| io::Error::other("invalid power command path"))?;
        seat_control::server::root_directory(dir)?;
        let metadata = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        if metadata.uid() == 0 && metadata.is_symlink() {
            path = dir.join(fs::read_link(&path)?);
            continue;
        }
        if metadata.uid() != 0
            || !metadata.is_file()
            || metadata.mode() & 0o022 != 0
            || metadata.mode() & 0o111 == 0
        {
            return Err(io::Error::other("unsafe orderly power command"));
        }
        return Ok(true);
    }
    Err(io::Error::other(
        "too many symlinks in orderly power command",
    ))
}

fn run_orderly(path: &Path) -> io::Result<Outcome> {
    let status = Command::new(path)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "orderly power command exited {status}"
        )));
    }
    Ok(Outcome::InitHandoff)
}
impl Linux {
    pub fn system(mode: SleepMode) -> Self {
        Self {
            power: "/sys/power".into(),
            mode,
            recording: None,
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
            recording: Some(root.join("effects")),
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
            .truncate(self.recording.is_some())
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(self.power.join(name))?;
        f.write_all(value.as_bytes())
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
        match orderly_command(operation) {
            None => self.sleep_supported(),
            Some(_) if self.recording.is_some() => Ok(true),
            Some(path) => orderly_available(path.to_path_buf()),
        }
    }
    fn execute(&self, operation: Operation) -> io::Result<Outcome> {
        if !self.supported(operation)? {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "operation not supported",
            ));
        }
        if let Some(recording) = &self.recording {
            let mut f = OpenOptions::new()
                .create(true)
                .append(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(recording)?;
            writeln!(f, "{}", operation.method())?;
        }
        if let Some(path) = orderly_command(operation) {
            return if self.recording.is_some() {
                Ok(Outcome::InitHandoff)
            } else {
                run_orderly(path)
            };
        }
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
    fn orderly_commands_use_the_alias_and_no_arguments_and_report_failure() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let d = tempfile::tempdir().unwrap();
        assert_eq!(
            orderly_command(Operation::PowerOff),
            Some(Path::new("/usr/bin/poweroff"))
        );
        assert_eq!(
            orderly_command(Operation::Reboot),
            Some(Path::new("/usr/bin/reboot"))
        );
        assert_eq!(orderly_command(Operation::Suspend), None);
        let helper = d.path().join("shutdown");
        let poweroff = d.path().join("poweroff");
        let reboot = d.path().join("reboot");
        fs::write(&helper, "#!/bin/sh\n[ \"$#\" -eq 0 ] || exit 99\ncase $0 in */poweroff) exit 0;; */reboot) exit 42;; *) exit 98;; esac\n").unwrap();
        fs::set_permissions(&helper, fs::Permissions::from_mode(0o700)).unwrap();
        symlink("shutdown", &poweroff).unwrap();
        symlink("shutdown", &reboot).unwrap();
        assert_eq!(run_orderly(&poweroff).unwrap(), Outcome::InitHandoff);
        assert!(run_orderly(&reboot).unwrap_err().to_string().contains("42"));
        assert_eq!(
            run_orderly(&d.path().join("missing")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(orderly_available(poweroff).is_err()); // Cannot trust /tmp as root command storage.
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
