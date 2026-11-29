// SPDX-License-Identifier: GPL-3.0-only
use super::*;
use std::sync::Mutex;
fn acl_payload(uid: u32) -> Vec<u8> {
    let mut v = vec![1];
    v.extend(uid.to_be_bytes());
    v
}
fn alive() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(true))
}
fn requester() -> seat_control::Requester {
    seat_control::Requester {
        pid: std::process::id(),
        start_time: 1,
    }
}
fn acl(path: &std::path::Path) -> String {
    let output = std::process::Command::new("getfacl")
        .args(["-cpn"])
        .arg(path)
        .output()
        .expect("getfacl required for disposable ACL fixture tests");
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap()
}
#[test]
fn discovery_loss_fences_permissions_rejects_creation_and_clears_acls() {
    let executor = Arc::new(async_executor::Executor::new());
    let run = executor.clone();
    server_execution::block_on(run.run(async move {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture-node");
        std::fs::write(&path, b"disposable").unwrap();
        let node = Node::fixture(&path, "seat-a", "fixture");
        let (events, incoming) = async_channel::bounded(128);
        let discovery = Discovery::fixture(Arc::new(Mutex::new(vec![node])));
        let health = discovery.lifetime();
        let mut state = State::new(
            discovery,
            Arc::new(Effects::new(2).unwrap()),
            executor,
            events.clone(),
        );
        let association = Association(1);
        let context = Uuid::now_v7();
        let alive = alive();
        state
            .operate(
                association,
                alive.clone(),
                Operation::OpenContext {
                    context,
                    seat: "seat-a".into(),
                    enabled: true,
                },
            )
            .await
            .unwrap();
        state
            .operate(
                association,
                alive.clone(),
                Operation::OpenAccess {
                    context,
                    requester: requester(),
                    payload: acl_payload(20001),
                },
            )
            .await
            .unwrap();
        assert!(acl(&path).contains("user:20001:rw-"));
        let permission = state.records[&context].permit.as_ref().unwrap().child();
        assert!(permission.is_open());
        // Simulate native owner exit before the policy task sees EOF. All
        // descendant broker permits and queued ACL work share this lifetime.
        health.store(false, Ordering::Release);
        assert!(!permission.is_open());
        let error = state
            .operate(
                association,
                alive.clone(),
                Operation::OpenAccess {
                    context,
                    requester: requester(),
                    payload: acl_payload(20002),
                },
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, Status::Stopping);
        assert!(error.fatal);
        assert_eq!(state.records[&context].accesses.len(), 1);
        state.reconcile_acls("seat-a").await.unwrap();
        assert!(!acl(&path).contains("user:20001:"));
        let (send, changes) = async_channel::bounded(1);
        drop(send);
        crate::forward_discovery(changes, events, health).await;
        assert!(state.run(incoming).await.is_err());
        assert!(!alive.load(Ordering::Acquire));
        let contents = acl(&path);
        assert!(!contents.contains("user:20001:"));
        assert!(!contents.contains("user:20002:"));
    }));
}

#[test]
fn uid_schema_is_exact() {
    for bytes in [
        &[][..],
        &[1],
        &[0, 0, 0, 0, 1],
        &[1, 255, 255, 255, 255],
        &[1, 0, 0, 0, 1, 0],
    ] {
        assert!(decode_uid(bytes).is_err());
    }
    assert_eq!(decode_uid(&acl_payload(1234)).unwrap(), 1234);
}
#[test]
fn empty_contexts_acl_refcounts_and_assignment_moves() {
    let executor = Arc::new(async_executor::Executor::new());
    let run = executor.clone();
    futures_lite::future::block_on(run.run(async move {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture-node");
        std::fs::write(&path, b"disposable").unwrap();
        let nodes = Arc::new(Mutex::new(Vec::new()));
        let discovery = Discovery::fixture(nodes.clone());
        let (events, _) = async_channel::bounded(128);
        let mut state = State::new(
            discovery,
            Arc::new(Effects::new(2).unwrap()),
            executor,
            events,
        );
        state.synthetic = true;
        let association = Association(1);
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        let c = Uuid::now_v7();
        for (id, seat) in [
            (a, "seat-empty"),
            (b, "seat-empty"),
            (c, "seat-destination"),
        ] {
            state
                .operate(
                    association,
                    alive(),
                    Operation::OpenContext {
                        context: id,
                        seat: seat.into(),
                        enabled: false,
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(state.seats.len(), 2);
        assert_eq!(state.records.len(), 3);
        let mut accesses = Vec::new();
        for id in [a, b] {
            let out = state
                .operate(
                    association,
                    alive(),
                    Operation::OpenAccess {
                        context: id,
                        requester: requester(),
                        payload: acl_payload(20001),
                    },
                )
                .await
                .unwrap();
            accesses.push(Uuid::from_slice(&out.payload).unwrap());
        }
        state
            .operate(association, alive(), Operation::EnableContext(a))
            .await
            .unwrap();
        // Retained demand precedes hardware discovery. A later event applies it.
        nodes
            .lock()
            .unwrap()
            .push(Node::fixture(&path, "seat-empty", "identity-one"));
        state.rescan().await.unwrap();
        assert!(acl(&path).contains("user:20001:rw-"));
        state
            .operate(association, alive(), Operation::EnableContext(b))
            .await
            .unwrap();
        state
            .operate(association, alive(), Operation::DisableContext(a))
            .await
            .unwrap();
        assert!(acl(&path).contains("user:20001:rw-"));
        assert_eq!(
            state
                .operate(
                    association,
                    alive(),
                    Operation::CloseAccess {
                        context: a,
                        access: accesses[1]
                    }
                )
                .await
                .unwrap_err()
                .status,
            Status::NotAuthorized
        );
        state
            .operate(
                association,
                alive(),
                Operation::CloseAccess {
                    context: b,
                    access: accesses[1],
                },
            )
            .await
            .unwrap();
        assert!(!acl(&path).contains("user:20001:"));
        state
            .operate(association, alive(), Operation::EnableContext(a))
            .await
            .unwrap();
        assert!(acl(&path).contains("user:20001:rw-"));
        let out = state
            .operate(
                association,
                alive(),
                Operation::OpenAccess {
                    context: c,
                    requester: requester(),
                    payload: acl_payload(20002),
                },
            )
            .await
            .unwrap();
        assert_ne!(accesses[0].as_bytes(), out.payload.as_slice());
        state
            .operate(association, alive(), Operation::EnableContext(c))
            .await
            .unwrap();
        nodes.lock().unwrap()[0] = Node::fixture(&path, "seat-destination", "identity-one");
        state.rescan().await.unwrap();
        let text = acl(&path);
        assert!(!text.contains("user:20001:"));
        assert!(text.contains("user:20002:rw-"));
        // Move to an untracked seat: withdrawal, no destination inventory.
        nodes.lock().unwrap()[0] = Node::fixture(&path, "seat-untracked", "identity-one");
        state.rescan().await.unwrap();
        assert!(!acl(&path).contains("user:20002:"));
        assert!(!state.seats.contains_key("seat-untracked"));
        state.disconnect(association).await.unwrap();
        assert!(state.records.is_empty());
        assert!(state.seats.is_empty());
        assert!(state.catalog.view("seat-empty").0.is_empty());
        assert_eq!(
            state
                .operate(
                    association,
                    alive(),
                    Operation::OpenContext {
                        context: a,
                        seat: "seat-empty".into(),
                        enabled: false
                    }
                )
                .await
                .unwrap_err()
                .status,
            Status::NotFound
        );
    }));
}
#[test]
fn final_endpoint_eof_is_independent_and_close_does_not_kill_siblings() {
    let executor = Arc::new(async_executor::Executor::new());
    let run = executor.clone();
    futures_lite::future::block_on(run.run(async move {
        let nodes = Arc::new(Mutex::new(Vec::new()));
        let (events, incoming) = async_channel::bounded(128);
        let mut state = State::new(
            Discovery::fixture(nodes),
            Arc::new(Effects::new(2).unwrap()),
            executor,
            events,
        );
        state.synthetic = true;
        let association = Association(1);
        let context = Uuid::now_v7();
        state
            .operate(
                association,
                alive(),
                Operation::OpenContext {
                    context,
                    seat: "seat-no-hardware".into(),
                    enabled: false,
                },
            )
            .await
            .unwrap();
        let mut endpoints = Vec::new();
        for _ in 0..2 {
            let result = state
                .operate(
                    association,
                    alive(),
                    Operation::OpenConnection {
                        context,
                        requester: requester(),
                        payload: vec![],
                    },
                )
                .await
                .unwrap();
            endpoints.push(result.fd.unwrap());
        }
        let duplicate = endpoints[0].try_clone().unwrap();
        drop(endpoints.remove(0));
        async_io::Timer::after(Duration::from_millis(10)).await;
        assert_eq!(state.records[&context].connections.len(), 2);
        drop(duplicate);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while state.records[&context].connections.len() != 1 {
            let event = server_execution::timeout(
                deadline.saturating_duration_since(std::time::Instant::now()),
                incoming.recv(),
            )
            .await
            .unwrap()
            .unwrap();
            if let Event::Broker(seat, event) = event {
                state.broker_event(&seat, event).await.unwrap();
            }
        }
        assert_eq!(state.records[&context].connections.len(), 1);
        drop(endpoints);
        state.disconnect(association).await.unwrap();
        assert!(state.records.is_empty());
    }));
}
