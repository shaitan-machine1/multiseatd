// SPDX-License-Identifier: GPL-3.0-only
//! Real private-bus effects/observer/sender probe; every machine effect records
//! to a disposable ordinary-file fixture. No host device discovery or effects.
use dbus::{blocking::Connection, channel::Channel};
use seat_control::{Operation as Control, Requester, lifecycle::Association};
use seat_power::{ACCESS, BUS_NAME, Capability, Client, Event, Mode, Operation};
use seat_powerd::{
    backlight::Catalog,
    bus::{Bus, State},
    core::Core,
    linux::{Linux, SleepMode},
};
use std::{
    cell::RefCell,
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
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("unauthorized") {
        let c = connection(&args[2]);
        let p = c.with_proxy(BUS_NAME, &args[3], Duration::from_secs(2));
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
    let (requests, incoming) = std::sync::mpsc::sync_channel::<()>(1);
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
        let text = std::fs::read_to_string("/proc/self/stat")?;
        let start = text
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .nth(19)
            .unwrap()
            .parse()
            .unwrap();
        let bytes = core
            .control(
                Association(1),
                Control::OpenAccess {
                    context,
                    requester: Requester {
                        pid: std::process::id(),
                        start_time: start,
                    },
                    payload: vec![],
                },
            )
            .unwrap();
        let id = uuid::Uuid::from_slice(&bytes).unwrap();
        let path = format!("/org/SGLogin/SeatPowerd/access/a{}", id.simple());
        let state = Rc::new(RefCell::new(State {
            core,
            backlights: lights,
        }));
        let bus = Bus::connect(Some(&daemon_address))?;
        let ex = async_executor::LocalExecutor::new();
        let result = futures_lite::future::block_on(ex.run(async {
            let work = async {
                bus.claim().await?;
                ready.send(path).unwrap();
                let tick = async {
                    while !done.load(Ordering::Acquire) {
                        {
                            let mut s = state.borrow_mut();
                            if incoming.try_recv().is_ok() {
                                s.core
                                    .control(Association(1), Control::CloseContext(context))
                                    .unwrap();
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
    let path = started.recv_timeout(Duration::from_secs(3))?;
    let root = Client::for_address(&address, Mode::Root, Duration::from_secs(2))?;
    let observer = Client::for_address(&address, Mode::Observer, Duration::from_secs(2))?;
    assert_eq!(observer.capability(Operation::Suspend)?, Capability::Yes);
    assert!(!observer.snapshot()?.preparing_for_sleep);
    assert!(observer.request(Operation::Suspend, false).is_err());
    let block = root.inhibit("sleep", "fixture", "hold", "block")?;
    assert_eq!(root.capability(Operation::Suspend)?, Capability::No);
    assert!(root.request(Operation::Suspend, false).is_err());
    assert_eq!(observer.snapshot()?.block_inhibited, "sleep");
    drop(block);
    // Same UID/root is not enough to borrow another process's normal access.
    assert!(
        std::process::Command::new(std::env::current_exe()?)
            .args(["unauthorized", &address, &path])
            .status()?
            .success()
    );
    let c = connection(&address);
    let p = c.with_proxy(BUS_NAME, &path, Duration::from_secs(2));
    let (yes,): (String,) = p.method_call(ACCESS, "CanSuspend", ())?;
    assert_eq!(yes, "yes");
    let (holder,): (dbus::arg::OwnedFd,) = p.method_call(
        ACCESS,
        "Inhibit",
        ("sleep", "fixture", "lock readiness", "delay"),
    )?;
    let _: () = p.method_call(ACCESS, "Suspend", ())?;
    assert!(observer.snapshot()?.preparing_for_sleep);
    // Context cleanup releases delay but does not cancel the admitted operation.
    requests.send(())?;
    drop(holder);
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut events = Vec::new();
    loop {
        events.extend(observer.dispatch()?);
        if events.contains(&Event::PrepareForSleep(false)) {
            break;
        }
        assert!(Instant::now() < deadline, "preparation failed to rearm");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(events.contains(&Event::PrepareForSleep(true)));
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
    root.request(Operation::Reboot, false)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !std::fs::read_to_string(fixture.path().join("effects"))?.contains("Reboot") {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(observer.snapshot()?.preparing_for_shutdown);
    stop.store(true, Ordering::Release);
    thread.join().unwrap()?;
    assert!(stopped.load(Ordering::Acquire));
    println!(
        "PASS: real private-bus public observation, root effects, exact sender, delay, admitted survival and init handoff (recording effects only)"
    );
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("private-bus: {error}");
        std::process::exit(1);
    }
}
