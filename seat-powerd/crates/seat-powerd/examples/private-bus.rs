// SPDX-License-Identifier: GPL-3.0-only
//! Real private-bus effects/observer/sender probe; every machine effect records
//! to a disposable ordinary-file fixture. No host device discovery or effects.
use dbus::{
    blocking::Connection,
    channel::{Channel, MatchingReceiver, Sender},
    message::MatchRule,
};
use seat_control::{Operation as Control, Requester, lifecycle::Association};
use seat_power::{
    ACCESS, BUS_NAME, Capability, Client, Event, Mode, OBJECT_PATH, Operation, SYSTEM, SYSTEM_PATH,
};
use seat_powerd::{
    backlight::Catalog,
    bus::{Bus, State},
    core::Core,
    linux::{Linux, SleepMode},
};
use std::{
    cell::RefCell,
    io::{Read, Write},
    os::fd::{FromRawFd, OwnedFd},
    process::{Command as Process, Stdio},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
fn connection(address: &str) -> Connection {
    let mut c = Channel::open_private(address).unwrap();
    c.register().unwrap();
    Connection::from(c)
}
enum Command {
    CloseContext,
    Open(
        Requester,
        std::sync::mpsc::SyncSender<Result<OwnedFd, seat_control::Status>>,
    ),
    Burst(std::sync::mpsc::SyncSender<()>),
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("unauthorized") {
        let c = connection(&args[2]);
        // Keep any deliberately inherited lifetime handle open during the
        // call. It must not authorize this different process.
        let _transferred = args
            .get(3)
            .map(|raw| unsafe { OwnedFd::from_raw_fd(raw.parse().unwrap()) });
        let p = c.with_proxy(BUS_NAME, OBJECT_PATH, Duration::from_secs(2));
        let result: Result<(String,), _> = p.method_call(ACCESS, "CanSuspend", ());
        assert!(
            result
                .unwrap_err()
                .name()
                .unwrap()
                .ends_with("NotAuthorized")
        );
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("opener") {
        let mut byte = [0];
        let mut stdin = std::io::stdin();
        stdin.read_exact(&mut byte)?;
        let c = connection(&args[2]);
        let p = c.with_proxy(BUS_NAME, OBJECT_PATH, Duration::from_secs(2));
        let (yes,): (String,) = p.method_call(ACCESS, "CanSuspend", ())?;
        assert_eq!(yes, "yes");
        let (_holder,): (dbus::arg::OwnedFd,) = p.method_call(
            ACCESS,
            "Inhibit",
            ("shutdown", "opener", "liveness", "block"),
        )?;
        std::io::stdout().write_all(b"y")?;
        std::io::stdout().flush()?;
        stdin.read_exact(&mut byte)?;
        return Ok(());
    }
    if unsafe { libc::geteuid() } != 0 {
        return Err("run through tests/private-bus.sh (isolated root user namespace)".into());
    }
    let address = std::env::var("DBUS_SESSION_BUS_ADDRESS")?;
    let fixture = tempfile::tempdir()?;
    std::fs::create_dir(fixture.path().join("power"))?;
    for (n, v) in [
        ("state", "mem"),
        ("wakeup_count", "42"),
        ("mem_sleep", "[s2idle] deep"),
    ] {
        std::fs::write(fixture.path().join("power").join(n), v)?;
    }
    let backend = Arc::new(Linux::fixture(fixture.path(), SleepMode::KernelDefault)?);
    let fixture_path = fixture.path().to_path_buf();
    let (stop, stopped) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (requests, incoming) = std::sync::mpsc::sync_channel::<Command>(1);
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let daemon_address = address.clone();
    let done = stop.clone();
    let exited = stopped.clone();
    let thread = std::thread::spawn(move || -> std::io::Result<()> {
        let lights = Catalog::fixture(&fixture_path)?;
        let context = uuid::Uuid::now_v7();
        let mut core = Core::new(backend, Duration::from_millis(100))?;
        core.control(
            Association(1),
            Control::OpenContext {
                context,
                seat: "seat-fixture".into(),
                enabled: false,
            },
        )
        .unwrap();
        let state = Rc::new(RefCell::new(State {
            core,
            backlights: lights,
        }));
        let bus = Bus::connect(Some(&daemon_address))?;
        let ex = async_executor::LocalExecutor::new();
        let result = futures_lite::future::block_on(ex.run(async {
            let work = async {
                bus.claim().await?;
                ready.send(()).unwrap();
                let tick = async {
                    while !done.load(Ordering::Acquire) {
                        {
                            let mut s = state.borrow_mut();
                            match incoming.try_recv() {
                                Ok(Command::CloseContext) => {
                                    s.core
                                        .control(Association(1), Control::CloseContext(context))
                                        .unwrap();
                                }
                                Ok(Command::Open(requester, reply)) => {
                                    let result = s.core.control(
                                        Association(1),
                                        Control::OpenService {
                                            context,
                                            requester,
                                            payload: Vec::new(),
                                        },
                                    );
                                    reply.send(result.map(Option::unwrap)).unwrap();
                                }
                                Ok(Command::Burst(ack)) => {
                                    for _ in 0..257 {
                                        bus.connection
                                            .send(
                                                dbus::Message::new_signal(
                                                    seat_power::OBJECT_PATH,
                                                    seat_power::OBSERVER,
                                                    "BacklightsChanged",
                                                )
                                                .unwrap(),
                                            )
                                            .unwrap();
                                    }
                                    ack.send(()).unwrap();
                                }
                                Err(_) => {}
                            }
                            s.core.tick(Instant::now()).map_err(std::io::Error::other)?;
                            bus.publish(&mut s)?;
                        }
                        async_io::Timer::after(Duration::from_millis(1)).await;
                    }
                    Ok(())
                };
                futures_lite::future::or(tick, bus.requests(state.clone())).await
            };
            futures_lite::future::or(bus.pump(), work).await
        }));
        exited.store(true, Ordering::Release);
        result
    });
    started.recv_timeout(Duration::from_secs(3))?;
    let open = |pid| {
        let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        let start_time = text
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .nth(19)
            .unwrap()
            .parse()
            .unwrap();
        let (reply, received) = std::sync::mpsc::sync_channel(1);
        requests
            .send(Command::Open(Requester { pid, start_time }, reply))
            .unwrap();
        received.recv_timeout(Duration::from_secs(2)).unwrap()
    };
    let c = connection(&address);
    let p = c.with_proxy(BUS_NAME, OBJECT_PATH, Duration::from_secs(2));
    let capability = || p.method_call::<(String,), _, _, _>(ACCESS, "CanSuspend", ());
    assert!(capability().is_err());
    let fd = open(std::process::id()).unwrap();
    assert_eq!(
        open(std::process::id()).unwrap_err(),
        seat_control::Status::Busy
    );
    let mut root = Client::for_address(&address, Mode::Root, Duration::from_secs(2))?;
    let mut observer = Client::for_address(&address, Mode::Observer, Duration::from_secs(2))?;
    assert_eq!(observer.capability(Operation::Suspend)?, Capability::Yes);
    assert!(!observer.snapshot()?.preparing_for_sleep);
    assert!(observer.request(Operation::Suspend).is_err());
    let block = root.inhibit("sleep", "fixture", "hold", "block")?;
    assert_eq!(root.capability(Operation::Suspend)?, Capability::Yes);
    assert!(root.request(Operation::Suspend).is_err());
    assert_eq!(observer.snapshot()?.block_inhibited, "sleep");
    let rows = root.list_inhibitors()?;
    assert_eq!(
        rows.system,
        vec![(
            "sleep".into(),
            "fixture".into(),
            "hold".into(),
            "block".into(),
            0,
            std::process::id()
        )]
    );
    assert!(rows.access.is_empty());
    assert!(
        p.method_call::<(), _, _, _>(ACCESS, "ListInhibitors", ())
            .is_err()
    );
    let duplicate = block.try_clone()?;
    drop(block);
    assert_eq!(observer.snapshot()?.block_inhibited, "sleep");
    drop(duplicate);
    // Same UID/root and a transferred FD are not enough to borrow another
    // process's grant. Inherit just a duplicate for this isolated fixture.
    use std::os::fd::AsRawFd;
    let duplicate = fd.try_clone()?;
    assert_eq!(
        unsafe { libc::fcntl(duplicate.as_raw_fd(), libc::F_SETFD, 0) },
        0
    );
    assert!(
        Process::new(std::env::current_exe()?)
            .args(["unauthorized", &address, &duplicate.as_raw_fd().to_string()])
            .status()?
            .success()
    );
    let (block,): (dbus::arg::OwnedFd,) = p.method_call(
        ACCESS,
        "Inhibit",
        ("shutdown", "fixture", "lifetime", "block"),
    )?;
    let system = c.with_proxy(BUS_NAME, SYSTEM_PATH, Duration::from_secs(2));
    let (forwarded,): (dbus::arg::OwnedFd,) = system.method_call(
        SYSTEM,
        "InhibitFor",
        (
            "shutdown",
            "fixture",
            "forwarded",
            "delay",
            1000u32,
            4321u32,
        ),
    )?;
    let rows = root.list_inhibitors()?;
    assert_eq!(
        rows.system,
        vec![(
            "shutdown".into(),
            "fixture".into(),
            "forwarded".into(),
            "delay".into(),
            1000,
            4321
        )]
    );
    assert_eq!(
        rows.access,
        vec![(
            "shutdown".into(),
            "fixture".into(),
            "lifetime".into(),
            "block".into(),
            0,
            std::process::id()
        )]
    );
    drop(forwarded);
    drop(fd);
    assert_eq!(capability()?.0, "yes");
    drop(duplicate);
    assert!(capability().is_err());
    let _fd = open(std::process::id()).unwrap();
    assert!(root.list_inhibitors()?.access.is_empty());
    drop(block);
    // Another process can hold the lifetime FD, but cannot keep a dead opener's
    // grant (or its inhibitor) alive.
    let mut opener = Process::new(std::env::current_exe()?)
        .args(["opener", &address])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let _retained = open(opener.id()).unwrap();
    opener.stdin.as_mut().unwrap().write_all(b"x")?;
    opener.stdout.as_mut().unwrap().read_exact(&mut [0])?;
    assert!(
        root.list_inhibitors()?
            .access
            .iter()
            .any(|record| record.1 == "opener")
    );
    opener.kill()?;
    opener.wait()?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !root.list_inhibitors()?.access.is_empty() {
        assert!(
            Instant::now() < deadline,
            "dead opener's inhibitor survived"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    let (holder,): (dbus::arg::OwnedFd,) = p.method_call(
        ACCESS,
        "Inhibit",
        ("sleep", "fixture", "lock readiness", "delay"),
    )?;
    let _: () = p.method_call(ACCESS, "Suspend", ())?;
    assert!(observer.snapshot()?.preparing_for_sleep);
    // Context cleanup releases delay but does not cancel the admitted operation.
    requests.send(Command::CloseContext)?;
    drop(holder);
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut events = Vec::new();
    loop {
        events.extend(observer.dispatch()?);
        if events.contains(&Event::ActionStopped(Operation::Suspend)) {
            break;
        }
        assert!(Instant::now() < deadline, "preparation failed to rearm");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(events.contains(&Event::ActionStarting(Operation::Suspend)));
    assert_eq!(
        std::fs::read_to_string(fixture.path().join("effects"))?,
        "Suspend\n"
    );
    let denied: Result<(String,), _> = p.method_call(ACCESS, "CanSuspend", ());
    assert!(denied.is_err());
    let rearm = root.inhibit("sleep", "fixture", "rearm", "delay")?;
    drop(rearm);
    assert!(!observer.snapshot()?.preparing_for_sleep);
    // A fixed fake init handoff remains preparing; it emits no false completion.
    root.request(Operation::Reboot)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !std::fs::read_to_string(fixture.path().join("effects"))?.contains("Reboot") {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(observer.snapshot()?.preparing_for_shutdown);
    // A synchronous reply may buffer more signals than one bounded dispatch
    // batch. Drain without depending on a fresh kernel readability edge.
    while !observer.dispatch()?.is_empty() {}
    let (ack, received) = std::sync::mpsc::sync_channel(1);
    requests.send(Command::Burst(ack))?;
    received.recv_timeout(Duration::from_secs(2))?;
    observer.snapshot()?;
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut backlights = 0;
    while backlights < 257 {
        let batch = observer.dispatch()?;
        assert!(batch.len() <= 128);
        backlights += batch
            .iter()
            .filter(|event| **event == Event::BacklightsChanged)
            .count();
        assert!(
            Instant::now() < deadline,
            "buffered signal burst was stranded"
        );
    }
    assert_eq!(backlights, 257);
    stop.store(true, Ordering::Release);
    thread.join().unwrap()?;
    assert!(stopped.load(Ordering::Acquire));
    // Replace the well-known owner with a recording responder. Old clients
    // must not forward even one request to it until explicit reconnection.
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let done = Arc::new(AtomicBool::new(false));
    let exit = done.clone();
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let replacement = std::thread::spawn(move || {
        let c = connection(&address);
        c.request_name(BUS_NAME, false, false, true).unwrap();
        c.start_receive(
            MatchRule::new_method_call(),
            Box::new(move |m, c| {
                observed.fetch_add(1, Ordering::AcqRel);
                assert_eq!(m.member().as_deref(), Some("CanSuspend"));
                c.send(m.method_return().append1("yes")).unwrap();
                true
            }),
        );
        ready.send(()).unwrap();
        while !exit.load(Ordering::Acquire) {
            c.process(Duration::from_millis(5)).unwrap();
        }
    });
    started.recv_timeout(Duration::from_secs(2))?;
    assert!(root.request(Operation::Reboot).is_err());
    assert!(observer.capability(Operation::Suspend).is_err());
    assert!(observer.dispatch().is_err());
    assert_eq!(calls.load(Ordering::Acquire), 0);
    root.reconnect()?;
    observer.reconnect()?;
    assert_eq!(
        calls.load(Ordering::Acquire),
        0,
        "reconnect replayed an operation"
    );
    assert_eq!(root.capability(Operation::Suspend)?, Capability::Yes);
    assert_eq!(observer.capability(Operation::Suspend)?, Capability::Yes);
    assert_eq!(calls.load(Ordering::Acquire), 2);
    assert_eq!(
        std::fs::read_to_string(fixture.path().join("effects"))?,
        "Suspend\nReboot\n"
    );
    done.store(true, Ordering::Release);
    replacement.join().unwrap();
    println!(
        "PASS: real private-bus public observation, root effects, exact sender, delay, admitted survival, init handoff, buffered dispatch and explicit owner reconnect (recording effects only)"
    );
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("private-bus: {error}");
        std::process::exit(1);
    }
}
