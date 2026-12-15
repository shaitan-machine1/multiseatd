use clap::Parser;
use seat_context::{Client, authority_from_environment, launch};
use std::{
    ffi::OsString,
    io,
    os::fd::{AsFd, AsRawFd},
};

#[derive(Parser)]
#[command(
    version,
    about = "Open a fresh managed seatd stream and exec without raw context authority"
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
        eprintln!("with-device: {error}");
        std::process::exit(1);
    }
}

fn run(args: Args) -> io::Result<()> {
    seat_wrapper::prepare()?;
    let notify = seat_wrapper::readiness_pipe(args.keep_notify_fd)?;
    let stream = {
        let authority = authority_from_environment()?;
        Client::system()
            .and_then(|client| client.open_seatd(authority.as_fd()))
            .map_err(io::Error::other)?
    };
    seat_wrapper::clear_seat_environment()?;
    launch::inheritable(stream.as_fd(), true)?;
    let raw = stream.as_raw_fd();
    // SAFETY: fresh single-threaded exec wrapper; the client and its authority
    // duplicate have been dropped. Set only the managed backend and stream.
    unsafe {
        std::env::set_var("LIBSEAT_BACKEND", "seatd");
        std::env::set_var("SEATD_FD", raw.to_string());
        let mut keep = vec![raw];
        keep.extend(notify);
        launch::close_unlisted(&keep)?;
    }
    Err(seat_wrapper::exec(&args.command))
}
