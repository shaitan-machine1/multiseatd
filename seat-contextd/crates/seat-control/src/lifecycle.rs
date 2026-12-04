//! Subdaemon shadow-context bookkeeping, with no VT or selection policy.
//! Callers retain effect/resource ownership; only confirmed cleanup may commit
//! closure. A control EOF fences resources but is not itself a cleanup receipt.
use crate::{MAX_CONTEXTS, Status, validate_id, validate_seat};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::Shutdown,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
        unix::net::UnixStream,
    },
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use uuid::Uuid;

/// Provider endpoint of an FD-only service. It has no application protocol;
/// final peer close, write shutdown, or unexpected bytes end the grant.
pub struct ServiceLifetime(UnixStream);
impl ServiceLifetime {
    pub fn pair() -> io::Result<(Self, OwnedFd)> {
        let (provider, client) = UnixStream::pair()?;
        Ok((Self(provider), client.into()))
    }
    pub fn is_alive(&self) -> bool {
        let mut byte = 0u8;
        loop {
            // PEEK without a control buffer never installs user-sent rights.
            let n = unsafe {
                libc::recv(
                    self.0.as_raw_fd(),
                    (&mut byte as *mut u8).cast(),
                    1,
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            if n >= 0 {
                return false;
            }
            match io::Error::last_os_error().kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => return true,
                _ => return false,
            }
        }
    }
    pub fn close(&self) {
        // Local revocation must also reach clients when workers temporarily
        // share the provider endpoint for liveness checks.
        let _ = self.0.shutdown(Shutdown::Both);
    }
}
impl AsFd for ServiceLifetime {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// Internal socket-association identity, never a client credential or wire field.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Association(pub u64);
#[derive(Clone)]
pub struct Lease {
    pub context: Uuid,
    pub seat: String,
    alive: Arc<AtomicBool>,
    enabled: Arc<AtomicBool>,
    epoch: Arc<AtomicU64>,
}
impl Lease {
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }
    pub fn is_enabled(&self) -> bool {
        self.is_alive() && self.enabled.load(Ordering::Acquire)
    }
    /// Capture before queued work; check again before effects/publication.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }
    pub fn admits(&self, epoch: u64) -> bool {
        self.is_enabled() && self.epoch() == epoch
    }
}
struct Entry {
    association: Association,
    lease: Lease,
    closing: bool,
}
pub struct Contexts {
    entries: BTreeMap<Uuid, Entry>,
    retiring: BTreeSet<Association>,
    limit: usize,
}
impl Contexts {
    pub fn new(limit: usize) -> Result<Self, Status> {
        if limit == 0 || limit > MAX_CONTEXTS {
            return Err(Status::InvalidArgument);
        }
        Ok(Self {
            entries: BTreeMap::new(),
            retiring: BTreeSet::new(),
            limit,
        })
    }
    pub fn open(
        &mut self,
        association: Association,
        context: Uuid,
        seat: &str,
        enabled: bool,
    ) -> Result<Lease, Status> {
        validate_id(context).map_err(|_| Status::InvalidArgument)?;
        validate_seat(seat).map_err(|_| Status::InvalidArgument)?;
        if association.0 == 0 {
            return Err(Status::InvalidArgument);
        }
        // A replacement association waits for actual old-association cleanup,
        // including errors or work still in progress. It cannot reset old state.
        if !self.retiring.is_empty() {
            return Err(Status::NotReady);
        }
        if let Some(entry) = self.entries.get(&context) {
            if entry.association == association
                && !entry.closing
                && entry.lease.seat == seat
                && entry.lease.enabled.load(Ordering::Acquire) == enabled
            {
                return Ok(entry.lease.clone());
            }
            return Err(Status::Busy);
        }
        if self.entries.len() >= self.limit {
            return Err(Status::LimitExceeded);
        }
        let lease = Lease {
            context,
            seat: seat.into(),
            alive: Arc::new(AtomicBool::new(true)),
            enabled: Arc::new(AtomicBool::new(enabled)),
            epoch: Arc::new(AtomicU64::new(1)),
        };
        self.entries.insert(
            context,
            Entry {
                association,
                lease: lease.clone(),
                closing: false,
            },
        );
        Ok(lease)
    }
    pub fn get(&self, association: Association, context: Uuid) -> Result<Lease, Status> {
        let entry = self.entries.get(&context).ok_or(Status::NotFound)?;
        if entry.association != association {
            return Err(Status::NotAuthorized);
        }
        if entry.closing || !entry.lease.is_alive() {
            return Err(Status::Stopping);
        }
        Ok(entry.lease.clone())
    }
    /// Fence enabled jobs before starting required withdrawal. Resource records
    /// and transport dispatch remain alive while the service performs that work.
    pub fn begin_disable(
        &mut self,
        association: Association,
        context: Uuid,
    ) -> Result<Lease, Status> {
        let lease = self.get(association, context)?;
        let previous = lease.epoch.fetch_add(1, Ordering::AcqRel);
        if previous == u64::MAX {
            lease.alive.store(false, Ordering::Release);
            return Err(Status::CriticalFailure);
        }
        lease.enabled.store(false, Ordering::Release);
        Ok(lease)
    }
    /// Called after the service has completed required enable effects. The
    /// service, not this registry, owns success receipts and queued job guards.
    pub fn commit_enable(&mut self, association: Association, context: Uuid) -> Result<(), Status> {
        let lease = self.get(association, context)?;
        lease.enabled.store(true, Ordering::Release);
        Ok(())
    }
    pub fn begin_close(
        &mut self,
        association: Association,
        context: Uuid,
    ) -> Result<Lease, Status> {
        let entry = self.entries.get_mut(&context).ok_or(Status::NotFound)?;
        if entry.association != association {
            return Err(Status::NotAuthorized);
        }
        entry.closing = true;
        entry.lease.alive.store(false, Ordering::Release);
        entry.lease.enabled.store(false, Ordering::Release);
        Ok(entry.lease.clone())
    }
    /// No timeout/EOF/error may call this in place of actual required settlement.
    pub fn commit_close(&mut self, association: Association, context: Uuid) -> Result<(), Status> {
        let entry = self.entries.get(&context).ok_or(Status::NotFound)?;
        if entry.association != association {
            return Err(Status::NotAuthorized);
        }
        if !entry.closing {
            return Err(Status::Busy);
        }
        self.entries.remove(&context);
        if !self
            .entries
            .values()
            .any(|entry| entry.association == association)
        {
            self.retiring.remove(&association);
        }
        Ok(())
    }
    /// Returns contexts the service must clean, retaining their original records.
    pub fn disconnect(&mut self, association: Association) -> Vec<Uuid> {
        let contexts: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.association == association)
            .map(|(id, _)| *id)
            .collect();
        if !contexts.is_empty() {
            self.retiring.insert(association);
        }
        for context in &contexts {
            self.begin_close(association, *context)
                .expect("selected own context");
        }
        contexts
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lifetime_has_no_hidden_client_copy_or_application_protocol() {
        use std::io::Write;
        let (lifetime, client) = ServiceLifetime::pair().unwrap();
        let duplicate = client.try_clone().unwrap();
        drop(client);
        assert!(lifetime.is_alive());
        drop(duplicate);
        assert!(!lifetime.is_alive());
        let (lifetime, client) = ServiceLifetime::pair().unwrap();
        UnixStream::from(client)
            .write_all(b"not a protocol")
            .unwrap();
        assert!(!lifetime.is_alive());
    }
    #[test]
    fn registry_does_not_select_a_single_enabled_context() {
        let mut contexts = Contexts::new(2).unwrap();
        let a = contexts
            .open(Association(1), Uuid::now_v7(), "seat", true)
            .unwrap();
        let b = contexts
            .open(Association(1), Uuid::now_v7(), "seat", true)
            .unwrap();
        assert!(a.is_enabled() && b.is_enabled());
        assert!(matches!(
            contexts.open(Association(1), Uuid::now_v7(), "seat", false),
            Err(Status::LimitExceeded)
        ));
    }
    #[test]
    fn duplicate_open_cannot_reset_eligibility_or_change_ownership() {
        let mut contexts = Contexts::new(2).unwrap();
        let id = Uuid::now_v7();
        let lease = contexts.open(Association(1), id, "seat0", true).unwrap();
        let epoch = lease.epoch();
        contexts.begin_disable(Association(1), id).unwrap();
        assert!(!lease.admits(epoch));
        assert!(matches!(
            contexts.open(Association(1), id, "seat0", true),
            Err(Status::Busy)
        ));
        assert!(matches!(
            contexts.open(Association(2), id, "seat0", false),
            Err(Status::Busy)
        ));
        contexts.commit_enable(Association(1), id).unwrap();
        assert!(lease.is_enabled());
        assert!(!lease.admits(epoch));
    }
    #[test]
    fn disconnect_fences_all_resources_and_waits_for_full_cleanup() {
        let mut contexts = Contexts::new(4).unwrap();
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        let old = contexts.open(Association(1), a, "seat-a", true).unwrap();
        contexts.open(Association(1), b, "seat-b", false).unwrap();
        assert_eq!(contexts.disconnect(Association(1)).len(), 2);
        assert!(!old.is_alive());
        assert!(matches!(
            contexts.get(Association(1), a),
            Err(Status::Stopping)
        ));
        assert!(matches!(
            contexts.open(Association(2), a, "seat-a", true),
            Err(Status::NotReady)
        ));
        contexts.commit_close(Association(1), a).unwrap();
        assert!(matches!(
            contexts.open(Association(2), a, "seat-a", true),
            Err(Status::NotReady)
        ));
        contexts.commit_close(Association(1), b).unwrap();
        let replacement = contexts.open(Association(2), a, "seat-a", true).unwrap();
        assert!(replacement.is_alive());
        assert!(!old.is_alive());
    }
    #[test]
    fn unknown_and_wrong_association_calls_fail_without_revival() {
        let mut contexts = Contexts::new(1).unwrap();
        let id = Uuid::now_v7();
        assert!(matches!(
            contexts.get(Association(1), id),
            Err(Status::NotFound)
        ));
        contexts
            .open(Association(1), id, "seat/absent", false)
            .unwrap();
        assert!(matches!(
            contexts.get(Association(2), id),
            Err(Status::NotAuthorized)
        ));
        assert_eq!(contexts.commit_close(Association(1), id), Err(Status::Busy));
        contexts.begin_close(Association(1), id).unwrap();
        assert_eq!(
            contexts.commit_enable(Association(1), id),
            Err(Status::Stopping)
        );
        contexts.commit_close(Association(1), id).unwrap();
        assert!(contexts.is_empty());
    }
}
