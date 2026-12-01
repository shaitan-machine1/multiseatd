use async_executor::LocalExecutor;
use clap::Parser;
use nix::sys::{
    signal::{SigSet, Signal},
    signalfd::{SfdFlags, SignalFd},
};
use seat_contextd::{
    bus::Bus,
    instance::InstanceLock,
    manager::{EFFECT_LIMIT, Manager},
};
use std::{
    collections::{BTreeSet, HashSet},
    io::{self, Write},
    os::fd::RawFd,
    path::PathBuf,
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

mod readiness;

#[derive(Parser)]
#[command(version, about = "All-seat context authority and VT policy daemon")]
struct Args {
    #[arg(long, default_value = "/etc/seat-contextd/manifest")]
    manifest_directory: PathBuf,
    #[arg(long, default_value = "/run/seat-contextd.lock")]
    lock_file: PathBuf,
    /// Explicit caller-selected private test bus. No ambient address override.
    #[arg(long)]
    bus_address: Option<String>,
    /// Claim only explicitly selected, disjoint native VTs; never claim recovery gettys.
    #[arg(long, value_delimiter = ',')]
    vts: Vec<u32>,
    /// Notify this inherited supervisor pipe after startup and manifest socket checks.
    #[arg(long)]
    ready_fd: Option<RawFd>,
}
fn main() {
    if let Err(error) = run(Args::parse()) {
        eprintln!("seat-contextd: {error}");
        std::process::exit(1);
    }
}
fn run(args: Args) -> io::Result<()> {
    if unsafe { libc::geteuid() } != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "seat-contextd requires root",
        ));
    }
    let mut ready = args.ready_fd.map(readiness::take_pipe).transpose()?;
    let _instance = InstanceLock::acquire(&args.lock_file)?;
    // Block before async/native worker creation. No allocating privileged fork callback.
    let _vt_signals = linux_vt::SignalMask::block()?;
    let mut mask = SigSet::empty();
    mask.add(Signal::SIGINT);
    mask.add(Signal::SIGTERM);
    mask.thread_block()?;
    let signals = SignalFd::with_flags(&mask, SfdFlags::SFD_NONBLOCK | SfdFlags::SFD_CLOEXEC)?;
    let signals = async_io::Async::new(signals)?;
    if ready.is_some() {
        let listening = async {
            readiness::wait_for_listeners(
                &args.manifest_directory,
                Instant::now() + Duration::from_secs(15),
            )
            .await?;
            Ok::<_, io::Error>(true)
        };
        let stopping = async {
            wait_for_stop(&signals).await?;
            Ok(false)
        };
        if !futures_lite::future::block_on(futures_lite::future::or(listening, stopping))? {
            return Ok(());
        }
    }
    let vts: BTreeSet<_> = args.vts.iter().copied().collect();
    if vts.len() != args.vts.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "duplicate VT claim",
        ));
    }
    let mut owner = if vts.is_empty() {
        None
    } else {
        Some(linux_vt::Owner::claim_all(&vts)?)
    };
    let executor = Rc::new(LocalExecutor::new());
    futures_lite::future::block_on(executor.run(async {
        let vt = owner.as_ref().map(linux_vt::Owner::control);
        if let Some(owner) = owner.as_mut() {
            seat_control::server::deadline(Instant::now() + EFFECT_LIMIT, owner.ready()).await?;
        }
        let manager = Arc::new(
            Manager::new(args.manifest_directory, vts, vt.clone()).map_err(io::Error::other)?,
        );
        if let Some(control) = &vt {
            manager
                .foreground(
                    Some(control.foreground().await?),
                    Instant::now() + EFFECT_LIMIT,
                )
                .await
                .map_err(io::Error::other)?;
        }
        let bus = Arc::new(Bus::connect(args.bus_address.as_deref())?);
        let pump_bus = bus.clone();
        let pump = executor.spawn(async move { pump_bus.pump().await });
        bus.claim().await?;
        bus.spawn_requests(&executor, manager.clone());
        let notices = owner
            .as_mut()
            .map(linux_vt::Owner::take_notices)
            .transpose()?;
        let native = native_events(manager.clone(), vt.clone(), notices);
        // Do not skip VT/resource cleanup if the supervisor went away.
        let notified = ready
            .take()
            .map_or(Ok(()), |mut pipe| pipe.write_all(b"\n"));
        let cleanup = Arc::new(Mutex::new(HashSet::new()));
        let scan = async {
            let mut revision = manager.revision();
            loop {
                let observed = manager.revision();
                if revision != observed {
                    bus.changed(observed)?;
                    revision = observed;
                }
                manager.observe_service_losses().map_err(io::Error::other)?;
                for id in manager.expired().map_err(io::Error::other)? {
                    if !cleanup.lock().unwrap().insert(id) {
                        continue;
                    }
                    let manager = manager.clone();
                    let cleanup = cleanup.clone();
                    executor
                        .spawn(async move {
                            if let Err(error) =
                                manager.remove(id, Instant::now() + EFFECT_LIMIT).await
                            {
                                eprintln!("seat-contextd context cleanup: {error}");
                            }
                            cleanup.lock().unwrap().remove(&id);
                        })
                        .detach();
                }
                async_io::Timer::after(Duration::from_millis(20)).await;
            }
        };
        let result = match notified {
            Err(error) => Err(error),
            Ok(()) => {
                futures_lite::future::or(
                    futures_lite::future::or(wait_for_stop(&signals), scan),
                    futures_lite::future::or(native, pump),
                )
                .await
            }
        };
        bus.requests.close();
        manager.fence();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut cleanup_ok = true;
        for id in manager.all_context_ids() {
            if let Err(error) = manager.remove(id, deadline).await {
                cleanup_ok = false;
                eprintln!("seat-contextd unresolved shutdown cleanup: {error}");
            }
        }
        if let Some(control) = vt {
            if cleanup_ok {
                seat_control::server::deadline(deadline, control.restore_all()).await?;
                seat_control::server::deadline(deadline, control.shutdown()).await?;
                if let Some(owner) = owner.as_mut() {
                    while !owner.join_if_finished()? {
                        if Instant::now() >= deadline {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "native VT owner did not join",
                            ));
                        }
                        async_io::Timer::after(Duration::from_millis(10)).await;
                    }
                }
            } else {
                eprintln!(
                    "seat-contextd: refusing VT restoration without completed resource withdrawal"
                );
            }
        }
        if !cleanup_ok {
            return Err(io::Error::other(
                "best-effort shutdown left unresolved cleanup",
            ));
        }
        result
    }))
}
async fn wait_for_stop(signals: &async_io::Async<SignalFd>) -> io::Result<()> {
    signals
        .read_with(|signal| {
            signal
                .read_signal()?
                .ok_or_else(|| io::Error::from(io::ErrorKind::WouldBlock))
        })
        .await?;
    Ok(())
}

async fn native_events(
    manager: Arc<Manager>,
    control: Option<linux_vt::Control>,
    notices: Option<linux_vt::Notices>,
) -> io::Result<()> {
    let (Some(control), Some(notices)) = (control, notices) else {
        return std::future::pending().await;
    };
    let ready = async_io::Async::new(notices.fd().try_clone_to_owned()?)?;
    loop {
        notices.clear_ready()?;
        while let Some(notice) = notices.try_next()? {
            let at = Instant::now() + EFFECT_LIMIT;
            match notice {
                linux_vt::Notice::ReleaseRequested => {
                    manager
                        .foreground(None, at)
                        .await
                        .map_err(io::Error::other)?;
                    control.acknowledge_release().await?;
                }
                linux_vt::Notice::ForegroundAcquired => {
                    manager
                        .foreground(Some(control.foreground().await?), at)
                        .await
                        .map_err(io::Error::other)?;
                    // Never VT_ACKACQ: acquisition is already complete.
                }
            }
        }
        ready.readable().await?;
    }
}
