use clap::Parser;
use seat_context::launch;
use std::{ffi::OsString, io};

#[derive(Parser)]
#[command(
    version,
    about = "Exec without inherited seat authority or device connections (not a sandbox)"
)]
struct Args {
    /// Inherit the single writable readiness pipe named by NOTIFY_FD.
    #[arg(long)]
    keep_notify_fd: bool,
    #[arg(required = true, trailing_var_arg = true)]
    command: Vec<OsString>,
}

fn main() {
    if let Err(error) = run(Args::parse()) {
        eprintln!("without-seat: {error}");
        std::process::exit(1);
    }
}

fn run(args: Args) -> io::Result<()> {
    seat_wrapper::prepare()?;
    let notify = seat_wrapper::readiness_pipe(args.keep_notify_fd)?;
    seat_wrapper::clear_seat_environment()?;
    // SAFETY: this fresh executable is single-threaded and owns no nonstandard
    // descriptors; inherited raw capabilities and all their duplicates are closed.
    unsafe { launch::close_unlisted(notify.as_slice())? };
    Err(seat_wrapper::exec(&args.command))
}
