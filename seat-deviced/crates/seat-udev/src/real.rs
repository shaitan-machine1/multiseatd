use crate::{DeviceKind, Event, Filter, Model, SeatDevice, SeatName, SeatNameError};
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use thiserror::Error;
use udev::{
    AsRawWithContext, Device, DeviceType, Enumerator, EventType, MonitorBuilder, MonitorSocket,
};

#[derive(Debug, Error)]
pub enum Error {
    #[error("device {0} does not exist or is not known to udev")]
    NotFound(PathBuf),
    #[error("device {0} has not completed udev initialization")]
    NotInitialized(PathBuf),
    #[error("device has invalid ID_SEAT: {0}")]
    InvalidSeat(#[from] SeatNameError),
    #[error("udev operation failed: {0}")]
    Udev(#[source] io::Error),
    #[error("could not inspect static uaccess node {path}: {source}")]
    StaticNode {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// A monitor-first libudev context plus a pure cached seat model.
///
/// libudev values never cross this API. The underlying crate is intentionally
/// built without its `send` feature, keeping this context on one event-loop
/// thread.
pub struct Context {
    model: Model,
    monitor: MonitorSocket,
}

impl Context {
    pub fn new() -> Result<Self, Error> {
        // Listen before enumeration so changes that race the initial scan are
        // queued and reconciled afterward.
        let monitor = MonitorBuilder::new()
            .and_then(MonitorBuilder::listen)
            .map_err(Error::Udev)?;
        let mut model = Model::default();
        for device in enumerate_devices()? {
            model.seed(device);
        }
        let mut context = Self { model, monitor };
        // Reconcile events queued during enumeration before exposing the initial
        // cache. Daemon startup must not publish the pre-monitor snapshot.
        while context.receive()?.is_some() {}
        Ok(context)
    }

    pub fn monitor_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: the returned descriptor cannot outlive this context, which
        // owns the monitor socket.
        unsafe { BorrowedFd::borrow_raw(self.monitor.as_raw_fd()) }
    }

    /// Drains one queued udev event. `Ok(None)` means the nonblocking monitor
    /// currently has no event. Ignored/uninitialized events produce an empty
    /// event vector.
    pub fn receive(&mut self) -> Result<Option<Vec<Event>>, Error> {
        let Some(event) = self.monitor.iter().next() else {
            return Ok(None);
        };
        let syspath = event.syspath().to_path_buf();
        let events = match event.event_type() {
            EventType::Remove => self.model.remove(&syspath),
            EventType::Add | EventType::Change | EventType::Bind | EventType::Unbind => {
                if !event.is_initialized() {
                    Vec::new()
                } else {
                    match semantic_device(&event) {
                        Ok(device) if relevant(&device) => self.model.add_or_change(device),
                        Ok(_) => self.model.remove(&syspath),
                        Err(Error::NotInitialized(_)) => Vec::new(),
                        Err(error) => return Err(error),
                    }
                }
            }
            EventType::Unknown => Vec::new(),
        };
        Ok(Some(events))
    }

    /// Read fresh libudev state rather than treating the monitor cache as a
    /// lossless journal. The daemon chooses its thread/schedule; no worker or
    /// executor is created here. A bounded monitor batch repairs scan races;
    /// any remaining queued events stay readable for ordinary receive calls.
    pub fn rescan(&mut self) -> Result<Vec<Event>, Error> {
        let mut events = self.model.reconcile(enumerate_devices()?);
        for _ in 0..64 {
            let Some(queued) = self.receive()? else { break };
            events.extend(queued);
        }
        Ok(events)
    }

    pub fn seats(&self) -> Vec<SeatName> {
        self.model.seats().into_iter().collect()
    }

    pub fn devices(&self, seat: &SeatName, filter: Filter) -> Vec<SeatDevice> {
        self.model.devices(seat, filter)
    }

    pub fn all_devices(&self) -> Vec<SeatDevice> {
        self.model.all_devices()
    }

    pub fn backlights(&self, seat: &SeatName) -> Vec<SeatDevice> {
        self.model.backlights(seat)
    }

    pub fn brokered_devices(&self, seat: &SeatName) -> Vec<SeatDevice> {
        self.model.brokered_devices(seat)
    }

    pub fn direct_access_devices(&self, seat: &SeatName) -> Vec<SeatDevice> {
        self.model.direct_access_devices(seat)
    }

    pub fn static_direct_access_nodes(&self, seat: &SeatName) -> Result<Vec<PathBuf>, Error> {
        if seat != &SeatName::seat0() {
            return Ok(Vec::new());
        }
        discover_static_direct_access_nodes(
            &self.model,
            Path::new("/run/udev/static_node-tags/uaccess"),
        )
    }

    pub fn lookup_syspath(&self, syspath: &Path) -> Result<SeatDevice, Error> {
        if let Some(device) = self.model.by_syspath(syspath) {
            return Ok(device);
        }
        let device = Device::from_syspath(syspath).map_err(|_| Error::NotFound(syspath.into()))?;
        semantic_device(&device)
    }

    pub fn lookup_devnum(&self, devnum: u64) -> Result<SeatDevice, Error> {
        if let Some(device) = self.model.by_devnum(devnum) {
            return Ok(device);
        }
        for kind in [DeviceType::Character, DeviceType::Block] {
            if let Ok(device) = Device::from_devnum(kind, devnum as libc::dev_t) {
                return semantic_device(&device);
            }
        }
        Err(Error::NotFound(format!("device number {devnum}").into()))
    }

    pub fn lookup_path(&self, path: &Path) -> Result<SeatDevice, Error> {
        let canonical = fs::canonicalize(path).map_err(|_| Error::NotFound(path.into()))?;
        if let Some(device) = self.model.by_devnode(&canonical) {
            return Ok(device);
        }
        if canonical.starts_with("/sys") {
            return self.lookup_syspath(&canonical);
        }
        let metadata = fs::metadata(&canonical).map_err(|_| Error::NotFound(path.into()))?;
        let file_type = metadata.file_type();
        let kind = if file_type.is_char_device() {
            DeviceType::Character
        } else if file_type.is_block_device() {
            DeviceType::Block
        } else {
            return Err(Error::NotFound(path.into()));
        };
        let device = Device::from_devnum(kind, metadata.rdev() as libc::dev_t)
            .map_err(|_| Error::NotFound(path.into()))?;
        semantic_device(&device)
    }
}

/// Owned raw discovery output, not another retained policy inventory.
#[derive(Clone, Debug)]
pub struct ResolvedDevice {
    pub device: SeatDevice,
    pub assignment: String,
}
#[derive(Debug)]
pub enum PhysicalHint {
    Add {
        syspath: PathBuf,
        identity: (u64, u64),
    },
    Remove {
        syspath: PathBuf,
    },
    Change {
        syspath: PathBuf,
    },
}
pub struct PhysicalMonitor {
    monitor: MonitorSocket,
}
impl PhysicalMonitor {
    pub fn new() -> Result<Self, Error> {
        Ok(Self {
            monitor: MonitorBuilder::new()
                .and_then(MonitorBuilder::listen)
                .map_err(Error::Udev)?,
        })
    }
    pub fn fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.monitor.as_raw_fd()) }
    }
    pub fn receive(&mut self) -> Result<Option<Option<PhysicalHint>>, Error> {
        let Some(event) = self.monitor.iter().next() else {
            return Ok(None);
        };
        let hint = match event.event_type() {
            EventType::Remove => Some(PhysicalHint::Remove {
                syspath: event.syspath().into(),
            }),
            EventType::Add if event.is_initialized() => {
                let device = semantic_initialized_device(&event)?;
                device.node_identity.map(|identity| PhysicalHint::Add {
                    syspath: device.syspath,
                    identity,
                })
            }
            EventType::Change | EventType::Bind | EventType::Unbind => Some(PhysicalHint::Change {
                syspath: event.syspath().into(),
            }),
            _ => None,
        };
        Ok(Some(hint))
    }
}
fn assignment_key(mut device: Device) -> String {
    let fallback = format!("node:{}", device.syspath().display());
    loop {
        if has_tag(&device, "seat")
            && let Some(id) = device
                .property_value("ID_FOR_SEAT")
                .filter(|id| !id.is_empty())
        {
            return format!("group:{}", id.to_string_lossy());
        }
        let Some(parent) = device.parent() else {
            return fallback;
        };
        device = parent;
    }
}
pub fn resolve_current(syspath: &Path) -> Result<Option<ResolvedDevice>, Error> {
    let raw = match Device::from_syspath(syspath) {
        Ok(device) => device,
        Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ENODEV)) => {
            return Ok(None);
        }
        Err(error) => return Err(Error::Udev(error)),
    };
    let device = match semantic_device(&raw) {
        Ok(device) => device,
        Err(Error::NotInitialized(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    if !device.brokerable() && !device.direct_access() {
        return Ok(None);
    }
    Ok(Some(ResolvedDevice {
        device,
        assignment: assignment_key(raw),
    }))
}
#[cfg(feature = "assign")]
pub struct InventoryScan {
    pub assignments: std::collections::BTreeMap<String, SeatName>,
    pub devices: Vec<ResolvedDevice>,
    pub static_nodes: Vec<PathBuf>,
}
#[cfg(feature = "assign")]
pub fn fresh_inventory() -> Result<InventoryScan, Error> {
    use crate::assign::{AssignmentBackend, RealAssignmentBackend};
    let mut assignments = std::collections::BTreeMap::new();
    for record in RealAssignmentBackend::system()
        .persisted()
        .map_err(|error| Error::Udev(io::Error::other(error)))?
    {
        assignments.insert(format!("group:{}", record.stable_id), record.seat);
    }
    let mut devices = Vec::new();
    let mut model = Model::default();
    for device in enumerate_devices()? {
        model.seed(device.clone());
        if let Some(resolved) = resolve_current(&device.syspath)? {
            assignments.insert(resolved.assignment.clone(), resolved.device.seat.clone());
            devices.push(resolved);
        }
    }
    let static_nodes = discover_static_direct_access_nodes(
        &model,
        Path::new("/run/udev/static_node-tags/uaccess"),
    )?;
    for path in &static_nodes {
        assignments.insert(format!("static:{}", path.display()), SeatName::seat0());
    }
    Ok(InventoryScan {
        assignments,
        devices,
        static_nodes,
    })
}

/// Stateless filtered enumeration for lazy daemon inventories. No unrelated
/// seat inventory or libudev object is retained by this call. Listen first.
pub fn enumerate_for_seats(
    seats: &std::collections::BTreeSet<SeatName>,
) -> Result<Vec<ResolvedDevice>, Error> {
    let mut enumerator = Enumerator::new().map_err(Error::Udev)?;
    enumerator.match_is_initialized().map_err(Error::Udev)?;
    let mut devices = Vec::new();
    for raw in enumerator.scan_devices().map_err(Error::Udev)? {
        if let Ok(device) = semantic_device(&raw)
            && seats.contains(&device.seat)
            && (device.brokerable() || device.direct_access())
        {
            devices.push(ResolvedDevice {
                device,
                assignment: assignment_key(raw),
            });
        }
    }
    Ok(devices)
}

/// Static direct-access tags, excluding broker families. The caller chooses
/// which seat inventories exist; static tags belong to seat0's udev mapping.
pub fn static_direct_nodes() -> Result<Vec<PathBuf>, Error> {
    let mut model = Model::default();
    for device in enumerate_devices()? {
        model.seed(device);
    }
    discover_static_direct_access_nodes(&model, Path::new("/run/udev/static_node-tags/uaccess"))
}

/// Read a fresh device catalog without opening devices or setting up a monitor.
pub fn enumerate_devices() -> Result<Vec<SeatDevice>, Error> {
    let mut enumerator = Enumerator::new().map_err(Error::Udev)?;
    enumerator.match_is_initialized().map_err(Error::Udev)?;
    let mut devices = Vec::new();
    for device in enumerator.scan_devices().map_err(Error::Udev)? {
        if let Ok(device) = semantic_device(&device)
            && relevant(&device)
        {
            devices.push(device);
        }
    }
    Ok(devices)
}

fn discover_static_direct_access_nodes(
    model: &Model,
    directory: &Path,
) -> Result<Vec<PathBuf>, Error> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(Error::StaticNode {
                path: directory.into(),
                source,
            });
        }
    };
    let mut nodes = std::collections::BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|source| Error::StaticNode {
            path: directory.into(),
            source,
        })?;
        let entry_path = entry.path();
        let path = match fs::canonicalize(&entry_path) {
            Ok(path) => path,
            Err(source) if source.kind() == io::ErrorKind::NotFound => continue,
            Err(source) => {
                return Err(Error::StaticNode {
                    path: entry_path,
                    source,
                });
            }
        };
        if model
            .by_devnode(&path)
            .is_some_and(|device| device.brokerable())
            || fs::metadata(&path)
                .ok()
                .and_then(|metadata| model.by_devnum(metadata.rdev()))
                .is_some_and(|device| device.brokerable())
        {
            continue;
        }
        nodes.insert(path);
    }
    Ok(nodes.into_iter().collect())
}

fn semantic_device(device: &Device) -> Result<SeatDevice, Error> {
    let syspath = device.syspath().to_path_buf();
    if !device.is_initialized() {
        return Err(Error::NotInitialized(syspath));
    }
    semantic_initialized_device(device)
}

fn semantic_initialized_device(device: &Device) -> Result<SeatDevice, Error> {
    let syspath = device.syspath().to_path_buf();
    let seat = match device.property_value("ID_SEAT") {
        Some(value) if !value.is_empty() => SeatName::parse(value.to_string_lossy().into_owned())?,
        _ => SeatName::seat0(),
    };
    let subsystem = device
        .subsystem()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_default();
    let sysname = device.sysname().to_string_lossy();
    let kind = classify_device(&subsystem, &sysname);
    let devnode = device
        .devnode()
        .map(|path| fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
    let node_identity = devnode
        .as_ref()
        .and_then(|path| fs::metadata(path).ok())
        .map(|metadata| (metadata.dev(), metadata.ino()));
    Ok(SeatDevice {
        syspath,
        devnode,
        node_identity,
        devnum: device.devnum(),
        seat,
        kind,
        uaccess: has_tag(device, "uaccess"),
        master_of_seat: has_tag(device, "master-of-seat"),
    })
}

fn classify_device(subsystem: &str, name: &str) -> DeviceKind {
    match subsystem {
        "drm" if numbered_node(name, "card") => DeviceKind::Drm,
        "drm" if numbered_node(name, "renderD") => DeviceKind::DrmRender,
        "input" if numbered_node(name, "event") => DeviceKind::Evdev,
        "hidraw" if numbered_node(name, "hidraw") => DeviceKind::Hidraw,
        "backlight" => DeviceKind::Backlight,
        _ => DeviceKind::Other,
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    #[test]
    fn only_primary_card_nodes_are_brokered_drm() {
        assert_eq!(classify_device("drm", "card0"), DeviceKind::Drm);
        assert_eq!(classify_device("drm", "renderD128"), DeviceKind::DrmRender);
        assert_eq!(classify_device("drm", "card0-HDMI-A-1"), DeviceKind::Other);
        assert_eq!(classify_device("drm", "controlD64"), DeviceKind::Other);
        let render = SeatDevice {
            syspath: "/sys/render".into(),
            devnode: Some("/dev/dri/renderD128".into()),
            devnum: None,
            node_identity: None,
            seat: SeatName::seat0(),
            kind: DeviceKind::DrmRender,
            uaccess: true,
            master_of_seat: false,
        };
        assert!(!render.brokerable());
        assert!(render.direct_access());
    }
}

fn numbered_node(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(|suffix| {
        !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_digit())
    })
}

fn relevant(device: &SeatDevice) -> bool {
    device.brokerable()
        || device.uaccess
        || device.master_of_seat
        || device.kind == DeviceKind::Backlight
}

type HasCurrentTag = unsafe extern "C" fn(*mut libc::c_void, *const libc::c_char) -> libc::c_int;

fn current_tag_api() -> Option<HasCurrentTag> {
    static API: std::sync::OnceLock<Option<HasCurrentTag>> = std::sync::OnceLock::new();
    *API.get_or_init(|| {
        // Older libudev/eudev lacks this symbol and uses non-sticky TAGS.
        // Resolve optionally rather than imposing a new minimum libudev ABI.
        // SAFETY: the symbol's signature is defined by libudev; the library
        // is linked for the lifetime of this process.
        let symbol =
            unsafe { libc::dlsym(libc::RTLD_DEFAULT, c"udev_device_has_current_tag".as_ptr()) };
        (!symbol.is_null())
            .then(|| unsafe { std::mem::transmute::<*mut libc::c_void, HasCurrentTag>(symbol) })
    })
}

pub(crate) fn has_tag(device: &Device, wanted: &str) -> bool {
    has_tag_with_api(device, wanted, current_tag_api())
}

fn has_tag_with_api(device: &Device, wanted: &str, api: Option<HasCurrentTag>) -> bool {
    if let Some(api) = api {
        let tag = std::ffi::CString::new(wanted).expect("internal tag has no NUL");
        // SAFETY: the device and tag are live for the duration of this call.
        return unsafe { api(device.as_raw().cast(), tag.as_ptr()) > 0 };
    }
    // Prefer CURRENT_TAGS even in compatibility implementations which expose
    // the property but not the API. An explicitly empty property is decisive.
    device
        .property_value("CURRENT_TAGS")
        .or_else(|| device.property_value("TAGS"))
        .is_some_and(|tags| tags.to_string_lossy().split(':').any(|tag| tag == wanted))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn environment_device() -> Device {
        use udev::{AsRaw, FromRawWithContext};
        unsafe extern "C" {
            fn udev_device_new_from_environment(context: *mut libc::c_void) -> *mut libc::c_void;
        }
        let context = udev::Udev::new().unwrap().into_raw();
        // SAFETY: context is live; the returned device and context are
        // transferred together into the matching udev ownership wrapper.
        let raw = unsafe { udev_device_new_from_environment(context.cast()) };
        assert!(!raw.is_null());
        unsafe { Device::from_raw_with_context(context, raw.cast()) }
    }

    #[test]
    fn uninitialized_event_is_rejected() {
        if std::env::var_os("SEAT_UDEV_UNINITIALIZED_FIXTURE").is_some() {
            let device = environment_device();
            assert!(!device.is_initialized());
            assert!(matches!(
                semantic_device(&device),
                Err(Error::NotInitialized(path)) if path == device.syspath()
            ));
            return;
        }
        // No real devnum or database entry: this is independent of whether
        // the host's /dev/null has been initialized by a running udev daemon.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "real::tests::uninitialized_event_is_rejected"])
            .env_clear()
            .env("SEAT_UDEV_UNINITIALIZED_FIXTURE", "1")
            .env("ACTION", "change")
            .env(
                "DEVPATH",
                "/devices/virtual/seat-udev-uninitialized-fixture",
            )
            .env("SUBSYSTEM", "seat-udev-test")
            .env("SEQNUM", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn current_tags_semantic_boundary() {
        // Construct actual libudev event objects from a child-only environment:
        // no global environment mutation, udev injection, or live-node writes.
        if let Ok(mode) = std::env::var("SEAT_UDEV_TAG_FIXTURE") {
            let device = environment_device();
            if mode == "legacy" {
                assert!(has_tag_with_api(&device, "uaccess", None));
                assert!(has_tag_with_api(&device, "master-of-seat", None));
                return;
            }
            // Compatibility implementations exposing CURRENT_TAGS must prefer
            // it. Modern libudev drops empty properties, so empty/absent current
            // tags require its API, not a property-presence heuristic.
            if device.property_value("CURRENT_TAGS").is_some() {
                assert!(!has_tag_with_api(&device, "uaccess", None));
                assert!(!has_tag_with_api(&device, "master-of-seat", None));
            }
            if current_tag_api().is_none() {
                return;
            }
            // Synthetic event objects have no initialized database entry. Test
            // the exact parser used after the separate readiness check.
            let parsed = semantic_initialized_device(&device).unwrap();
            assert!(!parsed.uaccess);
            assert!(!parsed.master_of_seat);
            let mut model = Model::default();
            let mut old = parsed.clone();
            old.uaccess = true;
            old.master_of_seat = true;
            model.seed(old);
            // Production receive removes devices that cease being relevant.
            let events = if relevant(&parsed) {
                model.add_or_change(parsed.clone())
            } else {
                model.remove(&parsed.syspath)
            };
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, Event::SeatRemoved(_)))
            );
            assert!(model.direct_access_devices(&parsed.seat).is_empty());
            return;
        }
        for mode in ["removed", "empty", "absent", "legacy"] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "real::tests::current_tags_semantic_boundary",
                    "--nocapture",
                ])
                .env("SEAT_UDEV_TAG_FIXTURE", mode)
                .env("ACTION", "change")
                .env("DEVPATH", "/devices/virtual/mem/null")
                .env("SUBSYSTEM", "mem")
                .env("DEVNAME", "/dev/null")
                .env("MAJOR", "1")
                .env("MINOR", "3")
                .env("SEQNUM", "1")
                .env("USEC_INITIALIZED", "1")
                .env("ID_SEAT", "seat-test")
                .env("TAGS", ":uaccess:master-of-seat:");
            command.env_remove("CURRENT_TAGS");
            if mode == "legacy" {
                command.env_remove("UDEV_DATABASE_VERSION");
            } else {
                command.env("UDEV_DATABASE_VERSION", "1");
                if mode == "removed" {
                    command.env("CURRENT_TAGS", ":other:");
                }
                if mode == "empty" {
                    command.env("CURRENT_TAGS", "");
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn static_nodes_are_sorted_deduplicated_and_exclude_brokered_devices() {
        let root = tempfile::tempdir().unwrap();
        let tags = root.path().join("tags");
        let devices = root.path().join("devices");
        fs::create_dir(&tags).unwrap();
        fs::create_dir(&devices).unwrap();

        let direct = devices.join("audio");
        let brokered = devices.join("event0");
        fs::write(&direct, b"").unwrap();
        fs::write(&brokered, b"").unwrap();
        symlink(&direct, tags.join("audio-a")).unwrap();
        symlink(&direct, tags.join("audio-b")).unwrap();
        symlink(&brokered, tags.join("event0")).unwrap();
        symlink(devices.join("missing"), tags.join("missing")).unwrap();

        let mut model = Model::default();
        model.seed(SeatDevice {
            syspath: "/sys/event0".into(),
            devnode: Some(fs::canonicalize(&brokered).unwrap()),
            devnum: Some(1),
            node_identity: None,
            seat: SeatName::seat0(),
            kind: DeviceKind::Evdev,
            uaccess: true,
            master_of_seat: false,
        });

        assert_eq!(
            discover_static_direct_access_nodes(&model, &tags).unwrap(),
            vec![fs::canonicalize(direct).unwrap()]
        );
    }

    #[test]
    fn static_nodes_exclude_brokered_device_numbers_even_under_other_names() {
        let directory = tempfile::tempdir().unwrap();
        symlink("/dev/null", directory.path().join("alias")).unwrap();
        let mut model = Model::default();
        model.seed(SeatDevice {
            syspath: "/sys/test-input".into(),
            devnode: Some("/dev/another-name".into()),
            devnum: Some(fs::metadata("/dev/null").unwrap().rdev()),
            node_identity: None,
            seat: SeatName::seat0(),
            kind: DeviceKind::Evdev,
            uaccess: true,
            master_of_seat: false,
        });
        assert!(
            discover_static_direct_access_nodes(&model, directory.path())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn missing_static_node_directory_is_empty() {
        let root = tempfile::tempdir().unwrap();
        assert!(
            discover_static_direct_access_nodes(&Model::default(), &root.path().join("missing"))
                .unwrap()
                .is_empty()
        );
    }
}
