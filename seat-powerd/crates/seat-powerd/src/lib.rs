// SPDX-License-Identifier: GPL-3.0-only
pub mod backlight;
pub mod bus;
pub mod core;
pub mod hardware;
pub mod identity;
pub mod linux;
use bus::{Bus, Shared, State};
use seat_control::{Status, lifecycle::Association, server::Socket};
use std::{
    cell::RefCell,
    fs::File,
    io::{self, Write},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: i32) {
    STOP.store(true, Ordering::Release);
}
pub struct Config {
    pub address: Option<String>,
    pub control: PathBuf,
    pub fixture: Option<PathBuf>,
    pub delay: Duration,
    pub sleep_mode: linux::SleepMode,
    pub ready: Option<File>,
}
struct Cleanup {
    state: Shared,
    association: Association,
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        self.state.borrow_mut().core.disconnect(self.association);
    }
}
async fn controls(listener: async_io::Async<UnixListener>, state: Shared) -> io::Result<()> {
    let mut next = 1u64;
    loop {
        let (stream, _) = listener.accept().await?;
        let association = Association(next);
        next = next
            .checked_add(1)
            .ok_or_else(|| io::Error::other("association IDs exhausted"))?;
        // Socket::new authenticates root SO_PEERCRED before any operation.
        let mut socket = match Socket::new(stream.into_inner()?) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("seat-powerd: rejected control peer: {e}");
                continue;
            }
        };
        let _cleanup = Cleanup {
            state: state.clone(),
            association,
        };
        let mut last = 0;
        loop {
            let request = match socket.receive().await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("seat-powerd: control association ended: {e}");
                    break;
                }
            };
            if request.reply || request.request_id <= last {
                break;
            }
            last = request.request_id;
            let result = request
                .operation()
                .map_err(|_| Status::InvalidArgument)
                .and_then(|op| state.borrow_mut().core.control(association, op));
            let (status, payload, fd) = match result {
                Ok(fd) => (Status::Success, Vec::new(), fd),
                Err(s) => (s, format!("{s:?}").into_bytes(), None),
            };
            if socket
                .send(request.response(status, payload, fd)?)
                .await
                .is_err()
            {
                break;
            }
        }
    }
}
/// Requires UID0, protected absolute socket parent, and an explicit bus endpoint
/// for private fixtures. Native effects are never selected by an automated test.
pub fn run(config: Config) -> io::Result<()> {
    if unsafe { libc::geteuid() } != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "seat-powerd requires root",
        ));
    }
    if config.fixture.is_some() && config.address.is_none() {
        return Err(io::Error::other("fixtures require an explicit private bus"));
    }
    let parent = config
        .control
        .parent()
        .ok_or_else(|| io::Error::other("control parent missing"))?;
    if parent == Path::new("/run/seat-powerd") && !parent.exists() {
        std::fs::create_dir(parent)?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
    }
    seat_control::server::root_directory(parent)?;
    let listener = UnixListener::bind(&config.control)?;
    std::fs::set_permissions(&config.control, std::fs::Permissions::from_mode(0o600))?;
    struct Remove(PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _remove = Remove(config.control.clone());
    let effects: Arc<dyn linux::Effects> = if let Some(root) = &config.fixture {
        Arc::new(linux::Linux::fixture(root, config.sleep_mode)?)
    } else {
        Arc::new(linux::Linux::system(config.sleep_mode))
    };
    let core = core::Core::new(effects, config.delay)?;
    let backlights = if let Some(root) = &config.fixture {
        backlight::Catalog::fixture(root)?
    } else {
        backlight::Catalog::system()
    };
    let state = Rc::new(RefCell::new(State { core, backlights }));
    let mut hardware = if config.fixture.is_some() {
        None
    } else {
        match hardware::Hardware::new() {
            Ok(h) => Some(h),
            Err(e) => {
                eprintln!("seat-powerd: hardware observation unavailable: {e}");
                None
            }
        }
    };
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = stop as *const () as usize;
        libc::sigemptyset(&mut action.sa_mask);
        libc::sigaction(libc::SIGTERM, &action, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &action, std::ptr::null_mut());
    }
    let bus = Bus::connect(config.address.as_deref())?;
    let ex = async_executor::LocalExecutor::new();
    let listener = async_io::Async::new(listener)?;
    futures_lite::future::block_on(ex.run(async {
        // The pump must be active before RequestName/credential RPCs.
        let work = async {
            bus.claim().await?;
            // The bus pump and request queue are active, and all request state is
            // initialized. Calls can be dispatched once this startup task yields.
            if let Some(mut pipe) = config.ready {
                pipe.write_all(b"\n")?;
            }
            let periodic = async {
                let mut scan = Instant::now();
                let mut retry_hardware = Instant::now() + Duration::from_secs(5);
                loop {
                    if STOP.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let now = Instant::now();
                    {
                        let mut s = state.borrow_mut();
                        // Publish the admission edge before dispatching an effect.
                        bus.publish(&mut s)?;
                        s.core.tick(now).map_err(io::Error::other)?;
                        if let Some(h) = &mut hardware {
                            match h.tick(now) {
                                Ok(buttons) => {
                                    s.core.set_lid(h.lid());
                                    s.core.events.extend(
                                        buttons.into_iter().map(seat_power::Event::ButtonPressed),
                                    );
                                }
                                Err(e) => {
                                    eprintln!("seat-powerd: input observation lost: {e}");
                                    s.core.set_lid(None);
                                    hardware = None;
                                    retry_hardware = now + Duration::from_secs(5);
                                }
                            }
                        }
                        if config.fixture.is_none() && hardware.is_none() && now >= retry_hardware {
                            hardware = hardware::Hardware::new().ok();
                            retry_hardware = now + Duration::from_secs(5);
                        }
                        if now >= scan {
                            if let Err(e) = s.backlights.reconcile() {
                                eprintln!("seat-powerd: backlight catalog observation failed: {e}");
                            }
                            scan = now + Duration::from_millis(500);
                        }
                        bus.publish(&mut s)?;
                    }
                    async_io::Timer::after(Duration::from_millis(10)).await;
                }
            };
            futures_lite::future::or(
                periodic,
                futures_lite::future::or(
                    bus.requests(state.clone()),
                    controls(listener, state.clone()),
                ),
            )
            .await
        };
        futures_lite::future::or(bus.pump(), work).await
    }))
}
