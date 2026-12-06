// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    catalog::{Catalog, Node},
    discovery::Discovery,
};
use dev_acl::AclRegistry;
use dev_broker::{
    broker::{Broker, Control, Event as BrokerEvent, RegisteredConnection},
    permit::Permit,
    resources::{ConnectionKey, Resources},
};
use seat_control::{
    MAX_CONTEXTS, MAX_RESOURCES, Operation, Status,
    lifecycle::{Association, Contexts, Lease, ServiceLifetime},
};
use server_execution::{Effects, oneshot};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixStream,
    },
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use uuid::Uuid;

#[derive(Debug)]
pub struct Outcome {
    pub fd: Option<OwnedFd>,
}
impl Outcome {
    fn empty() -> Self {
        Self { fd: None }
    }
}
#[derive(Debug)]
pub struct Failure {
    pub status: Status,
    pub detail: String,
    pub fatal: bool,
}
impl From<Status> for Failure {
    fn from(status: Status) -> Self {
        Self {
            status,
            detail: format!("{status:?}"),
            fatal: false,
        }
    }
}
impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self {
            status: Status::WithdrawalFailed,
            detail: error.to_string(),
            fatal: true,
        }
    }
}
pub enum Event {
    Request {
        association: Association,
        alive: Arc<AtomicBool>,
        operation: Operation,
        reply: oneshot::Sender<Result<Outcome, Failure>>,
    },
    Disconnect(Association),
    AclEnded {
        context: Uuid,
        key: Uuid,
    },
    Broker(String, BrokerEvent),
    Dirty,
    Stop,
    Fault(String),
}
struct Context {
    alive: Arc<AtomicBool>,
    lease: Lease,
    enabled: bool,
    permit: Option<Permit>,
    connections: BTreeMap<ConnectionKey, RegisteredConnection>,
    accesses: BTreeMap<Uuid, AclAccess>,
}
struct AclAccess {
    uid: u32,
    lifetime: Arc<ServiceLifetime>,
    _watch: async_executor::Task<()>,
}
impl Drop for AclAccess {
    fn drop(&mut self) {
        self.lifetime.close();
    }
}
impl Context {
    fn permission(&self, discovery: Arc<AtomicBool>) -> Permit {
        let lease = self.lease.clone();
        let alive = self.alive.clone();
        Permit::with_lifetime(move || {
            lease.is_alive() && alive.load(Ordering::Acquire) && discovery.load(Ordering::Acquire)
        })
    }
}
struct Seat {
    broker: Control,
    acl: AclRegistry,
    driver: async_executor::Task<io::Result<()>>,
    events: async_executor::Task<()>,
}
pub struct State {
    contexts: Contexts,
    records: BTreeMap<Uuid, Context>,
    seats: BTreeMap<String, Seat>,
    owners: BTreeMap<ConnectionKey, Uuid>,
    closed: VecDeque<(Association, Uuid)>,
    catalog: Catalog,
    discovery: Discovery,
    effects: Arc<Effects>,
    executor: Arc<async_executor::Executor<'static>>,
    events: async_channel::Sender<Event>,
    synthetic: bool,
}
impl State {
    pub fn new(
        discovery: Discovery,
        effects: Arc<Effects>,
        executor: Arc<async_executor::Executor<'static>>,
        events: async_channel::Sender<Event>,
    ) -> Self {
        Self {
            contexts: Contexts::new(MAX_CONTEXTS).unwrap(),
            records: BTreeMap::new(),
            seats: BTreeMap::new(),
            owners: BTreeMap::new(),
            closed: VecDeque::new(),
            catalog: Catalog::default(),
            discovery,
            effects,
            executor,
            events,
            synthetic: false,
        }
    }
    pub async fn run(&mut self, incoming: async_channel::Receiver<Event>) -> io::Result<()> {
        let mut failure = None;
        while let Ok(event) = incoming.recv().await {
            let result = match event {
                Event::Request {
                    association,
                    alive,
                    operation,
                    reply,
                } => {
                    let result = if alive.load(Ordering::Acquire) {
                        match server_execution::timeout(
                            Duration::from_secs(6),
                            self.operate(association, alive, operation),
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(error) => Err(error.into()),
                        }
                    } else {
                        Err(Status::Stopping.into())
                    };
                    let fatal = result
                        .as_ref()
                        .err()
                        .filter(|error| error.fatal)
                        .map(|error| error.detail.clone());
                    let _ = reply.send(result);
                    fatal.map_or(Ok(()), |message| Err(io::Error::other(message)))
                }
                Event::Disconnect(association) => self
                    .disconnect(association)
                    .await
                    .map_err(|error| io::Error::other(error.detail)),
                Event::AclEnded { context, key } => {
                    server_execution::timeout(Duration::from_secs(6), self.acl_ended(context, key))
                        .await
                        .and_then(|result| result)
                }
                Event::Broker(seat, event) => self.broker_event(&seat, event).await,
                Event::Dirty => self.rescan().await,
                Event::Stop => break,
                Event::Fault(error) => Err(io::Error::other(error)),
            };
            if let Err(error) = result {
                failure = Some(error);
                break;
            }
        }
        // Close admission before the finite best-effort shutdown window. A
        // deadline is an error, never evidence that delegated FDs were revoked.
        self.fence();
        match server_execution::timeout(Duration::from_secs(5), self.shutdown()).await {
            Ok(errors) => {
                for error in errors {
                    tracing::error!(%error,"device cleanup failed");
                    failure.get_or_insert(error);
                }
            }
            Err(error) => {
                tracing::error!(%error,"cleanup remains unsettled");
                failure.get_or_insert(error);
            }
        }
        if let Some(error) = failure {
            Err(error)
        } else {
            Ok(())
        }
    }
    fn fence(&mut self) {
        for context in self.records.values() {
            context.alive.store(false, Ordering::Release);
            if let Some(permission) = &context.permit {
                permission.fence();
            }
            for connection in context.connections.values() {
                connection.close.signal();
            }
            for access in context.accesses.values() {
                access.lifetime.close();
            }
        }
        for seat in self.seats.values() {
            seat.broker.emergency_stop();
        }
    }
    pub async fn shutdown(&mut self) -> Vec<io::Error> {
        self.fence();
        let results = futures_util::future::join_all(self.seats.values_mut().map(|seat| async {
            let (mut errors, broker) =
                futures_lite::future::zip(seat.acl.shutdown(), seat.broker.shutdown()).await;
            if let Err(error) = broker {
                errors.push(error);
            }
            errors
        }))
        .await;
        results.into_iter().flatten().collect()
    }
    fn context(&self, association: Association, id: Uuid) -> Result<&Context, Failure> {
        self.contexts.get(association, id)?;
        let context = self.records.get(&id).ok_or(Status::NotFound)?;
        if !context.alive.load(Ordering::Acquire) {
            return Err(Status::Stopping.into());
        }
        Ok(context)
    }
    fn add_seat(&mut self, name: &str) -> io::Result<()> {
        if self.seats.contains_key(name) {
            return Ok(());
        }
        let resources = Arc::new(Resources::new(8192)?);
        let (broker, control, incoming) = Broker::new(
            name.into(),
            self.synthetic,
            name == seat_control::VT_SEAT,
            resources,
            self.effects.clone(),
        );
        let failures = self.events.clone();
        let seat_name = name.to_owned();
        let driver = self.executor.spawn(async move {
            let result = broker.run().await;
            if let Err(error) = &result {
                let _ = failures
                    .send(Event::Fault(format!("broker {seat_name}: {error}")))
                    .await;
            }
            result
        });
        let events = self.events.clone();
        let name_owned = name.to_owned();
        let source = self.executor.spawn(async move {
            while let Some(event) = incoming.recv().await {
                if events
                    .send(Event::Broker(name_owned.clone(), event))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        self.seats.insert(
            name.into(),
            Seat {
                broker: control,
                acl: AclRegistry::new(8192, self.effects.clone())?,
                driver,
                events: source,
            },
        );
        Ok(())
    }
    pub async fn operate(
        &mut self,
        association: Association,
        alive: Arc<AtomicBool>,
        operation: Operation,
    ) -> Result<Outcome, Failure> {
        if !self.discovery.is_healthy()
            && matches!(
                &operation,
                Operation::OpenContext { .. }
                    | Operation::OpenService { .. }
                    | Operation::EnableContext(_)
            )
        {
            return Err(Failure {
                status: Status::Stopping,
                detail: "device discovery owner unavailable".into(),
                fatal: true,
            });
        }
        match operation {
            Operation::OpenContext {
                context,
                seat,
                enabled,
            } => {
                if self.closed.contains(&(association, context)) {
                    return Err(Status::NotFound.into());
                }
                let lease = self.contexts.open(association, context, &seat, enabled)?;
                if self.records.contains_key(&context) {
                    return Ok(Outcome::empty());
                }
                self.add_seat(&seat)?;
                let mut record = Context {
                    alive,
                    lease,
                    enabled,
                    permit: None,
                    connections: BTreeMap::new(),
                    accesses: BTreeMap::new(),
                };
                if enabled {
                    record.permit = Some(record.permission(self.discovery.lifetime()));
                }
                self.records.insert(context, record);
                self.rescan().await?;
                Ok(Outcome::empty())
            }
            Operation::OpenService {
                context, payload, ..
            } => {
                let record = self.context(association, context)?;
                if record.connections.len() + record.accesses.len() >= MAX_RESOURCES {
                    return Err(Status::LimitExceeded.into());
                }
                let fd = if payload.is_empty() {
                    self.open_stream(context).await?
                } else {
                    self.open_acl(context, decode_uid(&payload)?).await?
                };
                Ok(Outcome { fd: Some(fd) })
            }
            Operation::DisableContext(context) => {
                self.context(association, context)?;
                self.contexts.begin_disable(association, context)?;
                let record = self.records.get_mut(&context).unwrap();
                record.enabled = false;
                if let Some(permission) = record.permit.take() {
                    permission.fence();
                }
                let seat = record.lease.seat.clone();
                let keys = record.connections.keys().copied().collect();
                self.seats[&seat]
                    .broker
                    .withdraw_connections(keys, false)
                    .await?;
                self.reconcile_acls(&seat).await?;
                Ok(Outcome::empty())
            }
            Operation::EnableContext(context) => {
                let record = self.context(association, context)?;
                if record.enabled {
                    return Ok(Outcome::empty());
                }
                let seat = record.lease.seat.clone();
                let keys = record.connections.keys().copied().collect();
                let permission = record.permission(self.discovery.lifetime());
                let record = self.records.get_mut(&context).unwrap();
                record.enabled = true;
                record.permit = Some(permission.clone());
                // The actor serializes policy; transport ACK/EOF and actual
                // effects run independently on the explicit server executor.
                self.reconcile_acls(&seat).await?;
                self.seats[&seat]
                    .broker
                    .allow_connections(keys, permission)
                    .await?;
                self.contexts.commit_enable(association, context)?;
                Ok(Outcome::empty())
            }
            Operation::CloseContext(context) => {
                if self.closed.contains(&(association, context)) {
                    return Ok(Outcome::empty());
                }
                self.context(association, context)?;
                self.contexts.begin_close(association, context)?;
                self.close(association, context).await?;
                Ok(Outcome::empty())
            }
        }
    }
    async fn open_stream(&mut self, context: Uuid) -> Result<OwnedFd, Failure> {
        if self.owners.len() >= 4096 {
            return Err(Status::LimitExceeded.into());
        }
        let record = &self.records[&context];
        let seat = record.lease.seat.clone();
        let permission = record.permit.clone();
        let (server, client) = UnixStream::pair()?;
        let registered = self.seats[&seat]
            .broker
            .add_connection(server.into(), permission)
            .await?;
        self.owners.insert(registered.key, context);
        self.records
            .get_mut(&context)
            .unwrap()
            .connections
            .insert(registered.key, registered);
        Ok(client.into())
    }
    async fn open_acl(&mut self, context: Uuid, uid: u32) -> Result<OwnedFd, Failure> {
        if self
            .records
            .values()
            .map(|record| record.accesses.len())
            .sum::<usize>()
            >= 8192
        {
            return Err(Status::LimitExceeded.into());
        }
        let seat = self.records[&context].lease.seat.clone();
        let (lifetime, client) = ServiceLifetime::pair()?;
        let key = Uuid::now_v7();
        let lifetime = Arc::new(lifetime);
        let ready = async_io::Async::new(lifetime.as_fd().try_clone_to_owned()?)?;
        let events = self.events.clone();
        let peer = lifetime.clone();
        let watch = self.executor.spawn(async move {
            while peer.is_alive() {
                if ready.readable().await.is_err() {
                    break;
                }
            }
            peer.close();
            let _ = events.send(Event::AclEnded { context, key }).await;
        });
        self.records.get_mut(&context).unwrap().accesses.insert(
            key,
            AclAccess {
                uid,
                lifetime,
                _watch: watch,
            },
        );
        self.reconcile_acls(&seat).await?;
        Ok(client)
    }
    async fn acl_ended(&mut self, context: Uuid, key: Uuid) -> io::Result<()> {
        if let Some(record) = self.records.get_mut(&context)
            && record.accesses.remove(&key).is_some()
        {
            let seat = record.lease.seat.clone();
            self.reconcile_acls(&seat).await?;
        }
        Ok(())
    }
    fn demands(&mut self, seat: &str) -> io::Result<()> {
        let mut lifetimes = BTreeMap::<u32, Vec<_>>::new();
        let discovery = self.discovery.lifetime();
        for context in self.records.values().filter(|context| {
            discovery.load(Ordering::Acquire)
                && context.lease.seat == seat
                && context.enabled
                && context.lease.is_alive()
                && context.alive.load(Ordering::Acquire)
        }) {
            for access in context.accesses.values().filter(|a| a.lifetime.is_alive()) {
                lifetimes.entry(access.uid).or_default().push((
                    context.lease.clone(),
                    context.alive.clone(),
                    access.lifetime.clone(),
                ));
            }
        }
        let desired: BTreeSet<_> = lifetimes.keys().copied().collect();
        let acl = &mut self.seats.get_mut(seat).unwrap().acl;
        let obsolete: Vec<_> = acl.desired_users().difference(&desired).copied().collect();
        for uid in obsolete {
            acl.remove_acl_grant(uid);
        }
        for uid in desired {
            acl.add_acl_grant(uid)?;
        }
        acl.set_lifetime(move || {
            discovery.load(Ordering::Acquire)
                && lifetimes.values().all(|demand| {
                    demand.iter().any(|(lease, alive, peer)| {
                        lease.is_alive() && alive.load(Ordering::Acquire) && peer.is_alive()
                    })
                })
        });
        Ok(())
    }
    async fn reconcile_acls(&mut self, seat: &str) -> io::Result<()> {
        self.demands(seat)?;
        let view = self.catalog.view(seat);
        let acl = &mut self.seats.get_mut(seat).unwrap().acl;
        acl.clear_obsolete_device_acls(&view).await?;
        acl.refresh_device_acls(&view).await
    }
    async fn close(&mut self, association: Association, id: Uuid) -> Result<(), Failure> {
        let record = self.records.get_mut(&id).ok_or(Status::NotFound)?;
        record.enabled = false;
        if let Some(permission) = record.permit.take() {
            permission.fence();
        }
        for connection in record.connections.values() {
            connection.close.signal();
        }
        record.accesses.clear();
        let seat = record.lease.seat.clone();
        let keys = record.connections.keys().copied().collect();
        self.seats[&seat]
            .broker
            .withdraw_connections(keys, true)
            .await?;
        self.reconcile_acls(&seat).await?;
        let record = self.records.remove(&id).unwrap();
        for key in record.connections.keys() {
            self.owners.remove(key);
        }
        self.contexts.commit_close(association, id)?;
        self.closed.push_back((association, id));
        if self.closed.len() > 4096 {
            self.closed.pop_front();
        }
        if !self
            .records
            .values()
            .any(|context| context.lease.seat == seat)
        {
            // Inventory is disposed only after original-pin ACL clearing and
            // every broker job has actually settled.
            let mut owner = self.seats.remove(&seat).unwrap();
            let errors = owner.acl.shutdown().await;
            if !errors.is_empty() {
                self.seats.insert(seat, owner);
                return Err(io::Error::other(format!("ACL disposal: {errors:?}")).into());
            }
            owner.broker.shutdown().await?;
            owner.driver.await?;
            owner.events.cancel().await;
            self.catalog.forget_seat(&seat);
        }
        Ok(())
    }
    async fn disconnect(&mut self, association: Association) -> Result<(), Failure> {
        let ids = self.contexts.disconnect(association);
        for id in ids {
            self.close(association, id).await?;
        }
        Ok(())
    }
    pub async fn rescan(&mut self) -> io::Result<()> {
        if self.seats.is_empty() {
            return Ok(());
        }
        let seats = self.seats.keys().cloned().collect();
        let nodes = self.discovery.scan(seats).await?;
        self.apply_inventory(nodes).await
    }
    pub async fn apply_inventory(&mut self, nodes: Vec<Node>) -> io::Result<()> {
        let tracked = self.seats.keys().cloned().collect();
        Catalog::validate(&nodes, &tracked)?;
        self.catalog.fence_obsolete(&nodes);
        // All old assignments withdraw before ANY destination grant, including
        // tracked -> untracked and incarnation replacements at the same path.
        let seats: Vec<_> = self.seats.keys().cloned().collect();
        for seat in &seats {
            self.demands(seat)?;
            self.seats[seat]
                .broker
                .revoke_unlisted_devices(Catalog::brokers(&nodes, seat))
                .await?;
            self.seats
                .get_mut(seat)
                .unwrap()
                .acl
                .clear_obsolete_device_acls(&Catalog::view_of(&nodes, seat))
                .await?;
        }
        self.catalog.replace(nodes);
        for seat in seats {
            let view = self.catalog.view(&seat);
            self.seats
                .get_mut(&seat)
                .unwrap()
                .acl
                .refresh_device_acls(&view)
                .await?;
        }
        Ok(())
    }
    async fn broker_event(&mut self, seat: &str, event: BrokerEvent) -> io::Result<()> {
        let Some(owner) = self.seats.get(seat) else {
            return Ok(());
        };
        let broker = owner.broker.clone();
        match event {
            BrokerEvent::Open {
                key,
                path,
                permission,
                done,
            } => {
                let admission = self
                    .owners
                    .get(&key)
                    .and_then(|id| self.records.get(id))
                    .filter(|context| context.enabled && context.alive.load(Ordering::Acquire))
                    .and_then(|_| self.catalog.lookup(seat, &path, &permission));
                let (release, start) = oneshot::channel();
                broker.register_open(key, admission, start, done).await?;
                let _ = release.send(());
            }
            BrokerEvent::Publish {
                key,
                slot,
                permission,
                output,
                done,
            } => {
                if permission.is_open()
                    && self
                        .owners
                        .get(&key)
                        .and_then(|id| self.records.get(id))
                        .is_some_and(|context| {
                            context.enabled && context.alive.load(Ordering::Acquire)
                        })
                {
                    broker.publish(key, output).await?;
                } else {
                    broker.reject_publication(key, slot).await?;
                }
                if let Some(done) = done {
                    let _ = done.send(());
                }
            }
            BrokerEvent::Gone(key) => {
                if let Some(id) = self.owners.remove(&key)
                    && let Some(context) = self.records.get_mut(&id)
                {
                    context.connections.remove(&key);
                }
            }
        }
        Ok(())
    }
}
pub fn decode_uid(payload: &[u8]) -> Result<u32, Failure> {
    if payload.len() != 5 || payload[0] != 1 {
        return Err(Status::InvalidArgument.into());
    }
    let uid = u32::from_be_bytes(payload[1..].try_into().unwrap());
    if uid == u32::MAX {
        return Err(Status::InvalidArgument.into());
    }
    Ok(uid)
}
#[cfg(test)]
mod tests;
