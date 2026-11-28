// SPDX-License-Identifier: GPL-3.0-only
//! Root-owned physical policy, independent of desktop contexts. No idle or
//! handle-* inhibitors. Real evdev observations only; never a public bus method.
use seat_power::Operation;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    },
    path::PathBuf,
    time::{Duration, Instant},
};
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Action {
    #[default]
    Ignore,
    Suspend,
    PowerOff,
    Reboot,
}
impl Action {
    pub fn parse(s: &str) -> io::Result<Self> {
        match s {
            "ignore" => Ok(Self::Ignore),
            "suspend" => Ok(Self::Suspend),
            "poweroff" => Ok(Self::PowerOff),
            "reboot" => Ok(Self::Reboot),
            _ => Err(io::Error::other("invalid physical policy action")),
        }
    }
    pub fn operation(self) -> Option<Operation> {
        match self {
            Self::Ignore => None,
            Self::Suspend => Some(Operation::Suspend),
            Self::PowerOff => Some(Operation::PowerOff),
            Self::Reboot => Some(Operation::Reboot),
        }
    }
}
#[derive(Clone, Copy, Debug, Default)]
pub struct Policy {
    pub power: Action,
    pub sleep: Action,
    pub lid: Action,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
    Power,
    Sleep,
    Lid(bool),
    Lost,
}
pub struct Gate {
    policy: Policy,
    holdoff: Instant,
    last: BTreeMap<u8, Instant>,
    pub lid: Option<bool>,
}
impl Gate {
    pub fn new(policy: Policy, now: Instant) -> Self {
        Self {
            policy,
            holdoff: now + Duration::from_secs(2),
            last: BTreeMap::new(),
            lid: None,
        }
    }
    pub fn resumed(&mut self, now: Instant) {
        self.holdoff = now + Duration::from_secs(3);
    }
    pub fn observe(&mut self, event: Input, now: Instant) -> Option<Operation> {
        let (key, action) = match event {
            Input::Power => (1, self.policy.power),
            Input::Sleep => (2, self.policy.sleep),
            Input::Lid(closed) => {
                let changed = self.lid != Some(closed);
                self.lid = Some(closed);
                if !closed || !changed {
                    return None;
                }
                (3, self.policy.lid)
            }
            Input::Lost => {
                self.lid = None;
                return None;
            }
        };
        if now < self.holdoff
            || self
                .last
                .get(&key)
                .is_some_and(|t| now.saturating_duration_since(*t) < Duration::from_secs(2))
        {
            return None;
        }
        self.last.insert(key, now);
        action.operation()
    }
}
struct Device {
    file: File,
    path: PathBuf,
    identity: (u64, u64, u64),
    lid: Option<bool>,
    has_lid: bool,
    dropped: bool,
}
pub struct Hardware {
    monitor: udev::MonitorSocket,
    devices: BTreeMap<PathBuf, Device>,
    pub gate: Gate,
    next_scan: Instant,
}
fn ioctl_read(fd: i32, n: u8, bytes: &mut [u8]) -> io::Result<()> {
    let request = (2u64 << 30) | ((bytes.len() as u64) << 16) | ((b'E' as u64) << 8) | n as u64;
    if unsafe { libc::ioctl(fd, request as libc::c_ulong, bytes.as_mut_ptr()) } < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn bit(bytes: &[u8], n: usize) -> bool {
    bytes.get(n / 8).is_some_and(|v| v & (1 << (n % 8)) != 0)
}
impl Hardware {
    pub fn new(policy: Policy) -> io::Result<Self> {
        let monitor = udev::MonitorBuilder::new()?
            .match_subsystem("input")?
            .listen()?;
        let now = Instant::now();
        let mut this = Self {
            monitor,
            devices: BTreeMap::new(),
            gate: Gate::new(policy, now),
            next_scan: now,
        };
        this.scan()?;
        this.drain_hotplug()?;
        Ok(this)
    }
    fn scan(&mut self) -> io::Result<()> {
        let mut e = udev::Enumerator::new()?;
        e.match_subsystem("input")?;
        let mut live = std::collections::BTreeSet::new();
        for d in e.scan_devices()? {
            if !d.is_initialized()
                || d.property_value("ID_INPUT").is_none_or(|p| p != "1")
                || !d.sysname().to_string_lossy().starts_with("event")
            {
                continue;
            }
            let Some(path) = d.devnode() else { continue };
            let Some(devnum) = d.devnum() else { continue };
            let meta = match fs::metadata(path) {
                Ok(m) => m,
                Err(_) => continue,
            };
            if !meta.file_type().is_char_device() || meta.rdev() != devnum {
                continue;
            }
            let identity = (meta.dev(), meta.ino(), meta.rdev());
            let key = d.syspath().to_path_buf();
            live.insert(key.clone());
            if self
                .devices
                .get(&key)
                .is_some_and(|d| d.identity == identity)
            {
                continue;
            }
            if self.devices.len() >= 64 {
                return Err(io::Error::other(
                    "physical input observation limit exceeded",
                ));
            }
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC | libc::O_NOFOLLOW)
                .open(path)?;
            let m = file.metadata()?;
            if (m.dev(), m.ino(), m.rdev()) != identity {
                return Err(io::Error::other("input replaced during open"));
            }
            let mut keys = [0u8; 96];
            let mut switches = [0u8; 8];
            ioctl_read(file.as_raw_fd(), 0x21, &mut keys)?;
            ioctl_read(file.as_raw_fd(), 0x25, &mut switches)?;
            let has_lid = bit(&switches, 0);
            if !has_lid && !bit(&keys, 116) && !bit(&keys, 142) {
                continue;
            }
            let lid = if has_lid {
                let mut state = [0u8; 8];
                ioctl_read(file.as_raw_fd(), 0x1b, &mut state)?;
                Some(bit(&state, 0))
            } else {
                None
            };
            self.devices.insert(
                key,
                Device {
                    file,
                    path: path.into(),
                    identity,
                    lid,
                    has_lid,
                    dropped: false,
                },
            );
        }
        self.devices.retain(|p, _| live.contains(p));
        self.gate.lid = self.lid();
        self.next_scan = Instant::now() + Duration::from_secs(2);
        Ok(())
    }
    fn lid(&self) -> Option<bool> {
        let lids: Vec<_> = self.devices.values().filter(|d| d.has_lid).collect();
        if lids.is_empty() || lids.iter().any(|d| d.lid.is_none()) {
            None
        } else {
            Some(lids.iter().any(|d| d.lid == Some(true)))
        }
    }
    fn drain_hotplug(&mut self) -> io::Result<()> {
        let mut changed = false;
        for _ in 0..64 {
            if self.monitor.iter().next().is_none() {
                break;
            }
            changed = true;
        }
        if changed {
            self.scan()?;
        }
        Ok(())
    }
    pub fn tick(&mut self, now: Instant) -> io::Result<Vec<Operation>> {
        self.drain_hotplug()?;
        if now >= self.next_scan {
            self.scan()?;
        }
        let mut input = Vec::new();
        for d in self.devices.values_mut() {
            let m = fs::metadata(&d.path)?;
            if (m.dev(), m.ino(), m.rdev()) != d.identity {
                return Err(io::Error::other("physical input identity changed"));
            }
            for _ in 0..64 {
                let mut raw = vec![0u8; std::mem::size_of::<libc::input_event>()];
                match d.file.read(&mut raw) {
                    Ok(0) => {
                        return Err(io::Error::other("physical input EOF"));
                    }
                    Ok(n) if n == raw.len() => {}
                    Ok(_) => return Err(io::Error::other("partial evdev input")),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e),
                }
                let event =
                    unsafe { std::ptr::read_unaligned(raw.as_ptr().cast::<libc::input_event>()) };
                if event.type_ == 0 && event.code == 3 {
                    d.dropped = true;
                    d.lid = None;
                    input.push(Input::Lost);
                    continue;
                }
                if d.dropped {
                    if event.type_ == 0 && event.code == 0 {
                        if d.has_lid {
                            let mut state = [0u8; 8];
                            ioctl_read(d.file.as_raw_fd(), 0x1b, &mut state)?;
                            d.lid = Some(bit(&state, 0));
                        }
                        d.dropped = false;
                    }
                    continue;
                }
                if event.type_ == 1 && event.value == 1 {
                    match event.code {
                        116 => input.push(Input::Power),
                        142 => input.push(Input::Sleep),
                        _ => {}
                    }
                }
                if event.type_ == 5 && event.code == 0 && [0, 1].contains(&event.value) {
                    d.lid = Some(event.value == 1);
                }
            }
        }
        let lid = self.lid();
        if lid != self.gate.lid {
            input.push(match lid {
                Some(v) => Input::Lid(v),
                None => Input::Lost,
            });
        }
        Ok(input
            .into_iter()
            .filter_map(|e| self.gate.observe(e, now))
            .collect())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn configured_policy_repeat_resume_unknown() {
        let now = Instant::now();
        let mut g = Gate::new(
            Policy {
                power: Action::PowerOff,
                sleep: Action::Suspend,
                lid: Action::Suspend,
            },
            now,
        );
        assert_eq!(g.observe(Input::Power, now), None);
        let later = now + Duration::from_secs(3);
        assert_eq!(g.observe(Input::Power, later), Some(Operation::PowerOff));
        assert_eq!(g.observe(Input::Power, later), None);
        assert_eq!(g.observe(Input::Lid(true), later), Some(Operation::Suspend));
        assert_eq!(
            g.observe(Input::Lid(true), later + Duration::from_secs(3)),
            None
        );
        g.observe(Input::Lost, later);
        assert_eq!(g.lid, None);
        g.resumed(later);
        assert_eq!(g.observe(Input::Sleep, later), None);
        assert_eq!(
            g.observe(Input::Sleep, later + Duration::from_secs(4)),
            Some(Operation::Suspend)
        );
    }
}
