// SPDX-License-Identifier: GPL-3.0-only
//! Root-owned evdev observations only. No hardware event requests an effect.
use seat_power::Button;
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
fn button(kind: u16, code: u16, value: i32) -> Option<Button> {
    match (kind, code, value) {
        (1, 116, 1) => Some(Button::Power),
        (1, 142, 1) => Some(Button::Sleep),
        _ => None,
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
    pub fn new() -> io::Result<Self> {
        let monitor = udev::MonitorBuilder::new()?
            .match_subsystem("input")?
            .listen()?;
        let now = Instant::now();
        let mut this = Self {
            monitor,
            devices: BTreeMap::new(),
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
        self.next_scan = Instant::now() + Duration::from_secs(2);
        Ok(())
    }
    pub fn lid(&self) -> Option<bool> {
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
    pub fn tick(&mut self, now: Instant) -> io::Result<Vec<Button>> {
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
                if let Some(press) = button(event.type_, event.code, event.value) {
                    input.push(press);
                }
                if event.type_ == 5 && event.code == 0 && [0, 1].contains(&event.value) {
                    d.lid = Some(event.value == 1);
                }
            }
        }
        Ok(input)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_key_presses_become_button_observations() {
        assert_eq!(button(1, 116, 1), Some(Button::Power));
        assert_eq!(button(1, 142, 1), Some(Button::Sleep));
        assert_eq!(button(1, 116, 0), None);
        assert_eq!(button(1, 116, 2), None);
        assert_eq!(button(5, 0, 1), None);
    }
}
