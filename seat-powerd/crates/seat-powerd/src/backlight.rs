// SPDX-License-Identifier: GPL-3.0-only
//! Kernel backlights only. Opaque incarnation IDs never accept caller paths.
use crate::core::{Result, err};
use seat_power::BacklightRecord;
use std::{
    collections::BTreeMap,
    ffi::CString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};
use uuid::Uuid;
#[derive(Clone, Debug, PartialEq, Eq)]
struct Node {
    path: PathBuf,
    seat: String,
    identity: (u64, u64),
    name: String,
    connector: String,
}
struct Entry {
    id: String,
    node: Node,
    dir: File,
}
pub struct Catalog {
    entries: BTreeMap<PathBuf, Entry>,
    fixture: Option<PathBuf>,
    udev: Option<seat_udev::Context>,
    pub changed: bool,
}
impl Catalog {
    pub fn system() -> Result<Self> {
        Ok(Self {
            entries: BTreeMap::new(),
            fixture: None,
            udev: Some(seat_udev::Context::new().map_err(|e| err("Failed", e))?),
            changed: false,
        })
    }
    pub fn fixture(root: &Path) -> io::Result<Self> {
        let root = fs::canonicalize(root)?;
        if root == Path::new("/") || root.starts_with("/sys") {
            return Err(io::Error::other("unsafe fixture"));
        }
        Ok(Self {
            entries: BTreeMap::new(),
            fixture: Some(root.join("backlights")),
            udev: None,
            changed: false,
        })
    }
    fn discover(&mut self) -> Result<Vec<Node>> {
        let mut result = Vec::new();
        if let Some(root) = &self.fixture {
            let paths = match fs::read_dir(root) {
                Ok(p) => p,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
                Err(e) => return Err(e.into()),
            };
            for p in paths {
                let path = p?.path();
                if fs::symlink_metadata(&path)?.file_type().is_symlink() {
                    continue;
                }
                let seat = fs::read_to_string(path.join("seat"))?.trim().to_owned();
                seat_udev::SeatName::parse(seat.clone()).map_err(|e| err("Failed", e))?;
                result.push(Self::node(
                    &path,
                    seat,
                    fs::read_to_string(path.join("connector"))
                        .unwrap_or_default()
                        .trim()
                        .into(),
                )?);
            }
        } else {
            // Shared monitor-first classification includes ordinary backlight-only
            // nodes. A fresh scan also revalidates seat assignment before effects.
            let context = self.udev.as_mut().expect("system catalog context");
            let events = context.rescan().map_err(|e| err("Failed", e))?;
            self.changed |= !events.is_empty();
            for device in context
                .all_devices()
                .into_iter()
                .filter(|d| d.kind == seat_udev::DeviceKind::Backlight)
            {
                let raw = udev::Device::from_syspath(&device.syspath)?;
                let connector = raw
                    .property_value("ID_SEAT_POWER_CONNECTOR")
                    .map(|s| s.to_string_lossy().into_owned())
                    .unwrap_or_default();
                result.push(Self::node(
                    &device.syspath,
                    device.seat.to_string(),
                    connector,
                )?);
            }
        }
        if result.len() > 256 {
            return Err(err("LimitExceeded", "backlight catalog limit"));
        }
        Ok(result)
    }
    fn node(path: &Path, seat: String, connector: String) -> Result<Node> {
        let path = fs::canonicalize(path)?;
        let m = fs::metadata(&path)?;
        if !m.is_dir() {
            return Err(err("Failed", "backlight is not a directory"));
        }
        let name = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        Ok(Node {
            path,
            seat,
            identity: (m.dev(), m.ino()),
            name,
            connector,
        })
    }
    pub fn reconcile(&mut self) -> Result<()> {
        let nodes = self.discover()?;
        let mut old = std::mem::take(&mut self.entries);
        let mut next = BTreeMap::new();
        for node in nodes {
            let existing = old.remove(&node.path);
            let entry = if let Some(entry) = existing.filter(|e| e.node == node) {
                entry
            } else {
                self.changed = true;
                let dir = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
                    .open(&node.path)?;
                let m = dir.metadata()?;
                if (m.dev(), m.ino()) != node.identity {
                    return Err(err("NotReady", "backlight replaced while pinning"));
                }
                Entry {
                    id: Uuid::now_v7().to_string(),
                    node,
                    dir,
                }
            };
            next.insert(entry.node.path.clone(), entry);
        }
        self.changed |= !old.is_empty();
        self.entries = next;
        Ok(())
    }
    fn entry(&self, id: &str, seat: Option<&str>) -> Result<&Entry> {
        let e = self
            .entries
            .values()
            .find(|e| e.id == id)
            .ok_or_else(|| err("NotFound", "unknown or retired backlight"))?;
        if seat.is_some_and(|s| s != e.node.seat) {
            return Err(err("NotAuthorized", "backlight belongs to another seat"));
        }
        Ok(e)
    }
    fn attr(entry: &Entry, name: &str, write: bool) -> io::Result<File> {
        let name = CString::new(name).unwrap();
        let fd = unsafe {
            libc::openat(
                entry.dir.as_raw_fd(),
                name.as_ptr(),
                (if write {
                    libc::O_WRONLY
                } else {
                    libc::O_RDONLY
                }) | libc::O_CLOEXEC
                    | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    fn value(entry: &Entry, name: &str) -> Result<u32> {
        let mut value = String::new();
        Self::attr(entry, name, false)?
            .take(65)
            .read_to_string(&mut value)?;
        if value.len() > 64 {
            return Err(err("Failed", "oversized backlight attribute"));
        }
        value
            .trim()
            .parse()
            .map_err(|_| err("Failed", "invalid backlight value"))
    }
    fn values(entry: &Entry) -> Result<(u32, u32)> {
        let current = Self::value(entry, "brightness")?;
        let maximum = Self::value(entry, "max_brightness")?;
        if maximum == 0 || current > maximum {
            return Err(err("Failed", "invalid current/max bounds"));
        }
        Ok((current, maximum))
    }
    pub fn list(&mut self, seat: Option<&str>) -> Result<Vec<BacklightRecord>> {
        self.reconcile()?;
        self.entries
            .values()
            .filter(|e| seat.is_none_or(|s| e.node.seat == s))
            .map(|e| {
                let (c, m) = Self::values(e)?;
                Ok((
                    e.id.clone(),
                    e.node.name.clone(),
                    e.node.path.to_string_lossy().into_owned(),
                    e.node.connector.clone(),
                    c,
                    m,
                ))
            })
            .collect()
    }
    pub fn get(&mut self, seat: Option<&str>, id: &str) -> Result<(u32, u32)> {
        self.reconcile()?;
        Self::values(self.entry(id, seat)?)
    }
    pub fn set(&mut self, seat: Option<&str>, id: &str, value: u32) -> Result<u32> {
        self.reconcile()?;
        {
            let entry = self.entry(id, seat)?;
            let (_, max) = Self::values(entry)?;
            if value > max {
                return Err(err("InvalidArgument", "brightness exceeds current maximum"));
            }
        }
        // Open against pinned directory, then re-enumerate assignment/identity
        // immediately before the actual write. Never reopen by caller path.
        let mut attr = Self::attr(self.entry(id, seat)?, "brightness", true)?;
        self.reconcile()?;
        self.entry(id, seat)?;
        if self.fixture.is_some() {
            attr.set_len(0)?;
        }
        attr.write_all(value.to_string().as_bytes())?;
        self.reconcile()?;
        let (actual, _) = Self::values(self.entry(id, seat)?)?;
        self.changed = true;
        Ok(actual)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounds_seat_moves_hotplug_and_no_path_reuse() {
        let root = tempfile::tempdir().unwrap();
        let p = root.path().join("backlights/panel");
        fs::create_dir_all(&p).unwrap();
        for (n, v) in [
            ("seat", "seat-empty"),
            ("brightness", "5"),
            ("max_brightness", "10"),
            ("connector", "eDP-1"),
        ] {
            fs::write(p.join(n), v).unwrap();
        }
        let mut c = Catalog::fixture(root.path()).unwrap();
        let list = c.list(Some("seat-empty")).unwrap();
        let id = &list[0].0;
        assert_eq!(list[0].3, "eDP-1");
        assert!(c.set(Some("seat-other"), id, 6).is_err());
        assert!(c.set(None, id, 11).is_err());
        assert_eq!(c.set(Some("seat-empty"), id, 7).unwrap(), 7);
        fs::write(p.join("seat"), "seat-other").unwrap();
        assert!(c.set(Some("seat-empty"), id, 2).is_err());
        let new = c.list(Some("seat-other")).unwrap();
        assert_ne!(new[0].0, *id);
        fs::remove_dir_all(&p).unwrap();
        assert!(c.get(None, &new[0].0).is_err());
        fs::create_dir(&p).unwrap();
        for (n, v) in [
            ("seat", "seat-other"),
            ("brightness", "1"),
            ("max_brightness", "20"),
        ] {
            fs::write(p.join(n), v).unwrap();
        }
        assert!(c.set(None, &new[0].0, 1).is_err());
        assert_eq!(c.list(None).unwrap()[0].4, 1);
    }
}
