// SPDX-License-Identifier: GPL-3.0-only
use clap::Parser;
use std::{
    fs::File,
    io,
    os::fd::{FromRawFd, RawFd},
    path::PathBuf,
    time::Duration,
};

fn take_ready_pipe(fd: RawFd) -> io::Result<File> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a write-only pipe FD >= 3",
        )
    };
    if fd < 3 {
        return Err(invalid());
    }
    // SAFETY: inspect only the explicitly passed descriptor and adopt it once.
    unsafe {
        let mut stat: libc::stat = std::mem::zeroed();
        if libc::fstat(fd, &mut stat) < 0 {
            return Err(io::Error::last_os_error());
        }
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if stat.st_mode & libc::S_IFMT != libc::S_IFIFO || flags & libc::O_ACCMODE != libc::O_WRONLY
        {
            return Err(invalid());
        }
        if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(File::from_raw_fd(fd))
    }
}

#[derive(Parser)]
#[command(about = "Native power, inhibitor and kernel-backlight server")]
struct Args {
    #[arg(long)]
    bus_address: Option<String>,
    #[arg(long, default_value = "/run/seat-powerd/control.sock")]
    control_socket: PathBuf,
    /// Disposable recording fixtures only; requires explicit private bus.
    #[arg(long)]
    fixture: Option<PathBuf>,
    #[arg(long, default_value_t = 5000)]
    inhibit_delay_ms: u64,
    /// Notify this inherited pipe after claiming org.SGLogin.SeatPowerd.
    #[arg(long)]
    ready_fd: Option<RawFd>,
    #[arg(long,default_value="kernel-default",value_parser=["kernel-default","s2idle","deep"])]
    sleep_mode: String,
}
fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let mode = match args.sleep_mode.as_str() {
        "deep" => seat_powerd::linux::SleepMode::Deep,
        "s2idle" => seat_powerd::linux::SleepMode::S2idle,
        _ => seat_powerd::linux::SleepMode::KernelDefault,
    };
    seat_powerd::run(seat_powerd::Config {
        address: args.bus_address,
        control: args.control_socket,
        fixture: args.fixture,
        delay: Duration::from_millis(args.inhibit_delay_ms),
        sleep_mode: mode,
        ready: args.ready_fd.map(take_ready_pipe).transpose()?,
    })
}
