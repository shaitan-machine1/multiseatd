// SPDX-License-Identifier: GPL-3.0-only
//! Tracked-seat device incarnations. Pins are acquired before publication, and
//! obsolete epochs are fenced before any asynchronous withdrawal starts.
use dev_acl::{DeviceView, NodeSpec, PinnedNode};
use dev_broker::{
    device::{AllowedDevice, DeviceId, DeviceKind},
    permit::Permit,
};
use seat_udev::ResolvedDevice;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

pub const NODE_LIMIT: usize = 8192;
#[derive(Clone)]
pub struct Node {
    pub seat: String,
    pub spec: NodeSpec,
    pub broker: Option<AllowedDevice>,
    pub epoch: Permit,
}
impl Node {
    pub fn same(&self, other: &Self) -> bool {
        self.seat == other.seat && self.spec == other.spec && self.broker == other.broker
    }
    pub fn observed(resolved: ResolvedDevice) -> io::Result<Option<Self>> {
        let device = resolved.device;
        let Some(path) = device.devnode else {
            return Ok(None);
        };
        let pin = match PinnedNode::open(&path) {
            Ok(pin) => Arc::new(pin),
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(libc::ENOENT | libc::ENODEV | libc::ELOOP)
                ) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let identity = pin.identity();
        if !identity.is_device()
            || device.devnum != Some(identity.device_number())
            || !device
                .node_identity
                .is_some_and(|inode| identity.same_inode(inode))
        {
            return Ok(None);
        }
        let kind = match device.kind {
            seat_udev::DeviceKind::Drm => Some(DeviceKind::DrmPrimary),
            seat_udev::DeviceKind::Evdev => Some(DeviceKind::Evdev),
            seat_udev::DeviceKind::Hidraw => Some(DeviceKind::Hidraw),
            _ => None,
        };
        let key = device.syspath.to_string_lossy().into_owned();
        let broker = kind
            .map(|kind| {
                AllowedDevice::canonicalized(
                    DeviceId::new(key.clone()),
                    &path,
                    identity.device_number(),
                    kind,
                )
            })
            .transpose()?;
        if broker.as_ref().is_some_and(|broker| {
            !broker.same_inode(device.node_identity.expect("validated inode"))
        }) {
            return Ok(None);
        }
        Ok(Some(Self {
            seat: device.seat.to_string(),
            spec: NodeSpec {
                key,
                path,
                identity,
                pin,
                admitted: true,
                grant_eligible: broker.is_none(),
            },
            broker,
            epoch: Permit::new(),
        }))
    }
    pub fn static_node(path: &Path) -> io::Result<Self> {
        let pin = Arc::new(PinnedNode::open(path)?);
        if !pin.identity().is_device() {
            return Err(io::Error::other("static uaccess tag is not a device node"));
        }
        Ok(Self {
            seat: "seat0".into(),
            spec: NodeSpec {
                key: format!("static:{}", path.display()),
                path: path.into(),
                identity: pin.identity(),
                pin,
                admitted: true,
                grant_eligible: true,
            },
            broker: None,
            epoch: Permit::new(),
        })
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture_file(path: &Path, seat: &str, key: &str) -> io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        seat_udev::SeatName::parse(seat.to_owned()).map_err(io::Error::other)?;
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(io::Error::other(
                "fixture requires a disposable regular file, no links/devices",
            ));
        }
        let pin = Arc::new(PinnedNode::open(path)?);
        if pin.identity() != dev_acl::NodeIdentity::from_metadata(&metadata)? {
            return Err(io::Error::other("fixture identity changed"));
        }
        Ok(Self {
            seat: seat.into(),
            spec: NodeSpec {
                key: key.into(),
                path: path.into(),
                identity: pin.identity(),
                pin,
                admitted: true,
                grant_eligible: true,
            },
            broker: None,
            epoch: Permit::new(),
        })
    }
    #[cfg(test)]
    pub fn fixture(path: &Path, seat: &str, key: &str) -> Self {
        Self::fixture_file(path, seat, key).unwrap()
    }
}
#[derive(Default)]
pub struct Catalog {
    nodes: BTreeMap<String, Node>,
}
impl Catalog {
    pub fn validate(nodes: &[Node], seats: &BTreeSet<String>) -> io::Result<()> {
        if nodes.len() > NODE_LIMIT {
            return Err(io::Error::other("tracked node limit"));
        }
        let mut keys = BTreeSet::new();
        let mut identities = BTreeSet::new();
        let mut paths = BTreeSet::new();
        for node in nodes {
            if !seats.contains(&node.seat)
                || !keys.insert(&node.spec.key)
                || !paths.insert(&node.spec.path)
                || !identities.insert(node.spec.identity)
                || node.spec.pin.identity() != node.spec.identity
            {
                return Err(io::Error::other("inconsistent tracked inventory"));
            }
        }
        Ok(())
    }
    /// Publish only after ALL old-seat broker and ACL withdrawal has settled.
    pub fn replace(&mut self, nodes: Vec<Node>) {
        self.nodes = nodes
            .into_iter()
            .map(|mut node| {
                if let Some(old) = self.nodes.get(&node.spec.key).filter(|old| old.same(&node)) {
                    node.epoch = old.epoch.clone();
                }
                (node.spec.key.clone(), node)
            })
            .collect();
    }
    pub fn fence_obsolete(&self, nodes: &[Node]) {
        let next: BTreeMap<_, _> = nodes.iter().map(|node| (&node.spec.key, node)).collect();
        for (key, old) in &self.nodes {
            if !next.get(key).is_some_and(|new| old.same(new)) {
                old.epoch.fence();
            }
        }
    }
    pub fn lookup(
        &self,
        seat: &str,
        path: &Path,
        permission: &Permit,
    ) -> Option<(AllowedDevice, Permit)> {
        let node = self
            .nodes
            .values()
            .find(|node| node.seat == seat && node.spec.path == path)?;
        let permit = permission.gated(node.epoch.gate());
        if !permit.is_open() {
            return None;
        }
        Some((node.broker.clone()?, permit))
    }
    pub fn view(&self, seat: &str) -> View {
        Self::view_of(self.nodes.values(), seat)
    }
    pub fn view_of<'a>(nodes: impl IntoIterator<Item = &'a Node>, seat: &str) -> View {
        View(
            nodes
                .into_iter()
                .filter(|node| node.seat == seat)
                .map(|node| node.spec.clone())
                .collect(),
        )
    }
    pub fn brokers(nodes: &[Node], seat: &str) -> BTreeMap<PathBuf, AllowedDevice> {
        nodes
            .iter()
            .filter(|node| node.seat == seat)
            .filter_map(|node| {
                node.broker
                    .as_ref()
                    .map(|broker| (broker.path.clone(), broker.clone()))
            })
            .collect()
    }
    pub fn forget_seat(&mut self, seat: &str) {
        self.nodes.retain(|_, node| {
            if node.seat == seat {
                node.epoch.fence();
                false
            } else {
                true
            }
        });
    }
}
pub struct View(pub Vec<NodeSpec>);
impl DeviceView for View {
    fn current_nodes(&self) -> Vec<NodeSpec> {
        self.0.clone()
    }
    fn contains(&self, node: &NodeSpec) -> bool {
        self.0.iter().any(|next| {
            next.admitted
                && next.grant_eligible
                && next.key == node.key
                && next.identity == node.identity
        })
    }
}

#[cfg(test)]
mod fixture_tests {
    use super::*;
    #[test]
    fn fixture_accepts_only_unlinked_regular_files_and_valid_seats() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("node");
        std::fs::write(&path, b"disposable").unwrap();
        let node = Node::fixture_file(&path, "seat-test", "test").unwrap();
        assert!(node.broker.is_none());
        assert!(Node::fixture_file(&path, "invalid", "test").is_err());
        let link = root.path().join("symlink");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(Node::fixture_file(&link, "seat-test", "test").is_err());
        std::fs::hard_link(&path, root.path().join("hardlink")).unwrap();
        assert!(Node::fixture_file(&path, "seat-test", "test").is_err());
        assert!(Node::fixture_file(root.path(), "seat-test", "test").is_err());
        let fifo = root.path().join("fifo");
        let c_path = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        assert!(Node::fixture_file(&fifo, "seat-test", "test").is_err());
    }
}
