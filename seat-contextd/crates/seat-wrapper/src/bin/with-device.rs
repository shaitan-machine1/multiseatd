use clap::Parser;
use seat_context::{AUTHORITY_ENV, Client, authority_from_environment, launch};
use std::{
    ffi::OsString,
    io,
    os::fd::{AsFd, AsRawFd, RawFd},
};

#[derive(Parser)]
#[command(
    version,
    about = "Open a fresh managed seatd stream and exec without raw context authority"
)]
struct Args {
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
    let (marked, stream) = {
        let authority = authority_from_environment()?;
        // The SDK validated this marker and duplicated its FD. It left the
        // original open; only this single-threaded wrapper can close it.
        let marked = std::env::var(AUTHORITY_ENV)
            .map_err(io::Error::other)?
            .parse::<RawFd>()
            .map_err(io::Error::other)?;
        let stream = Client::system()
            .and_then(|client| client.open_seatd(authority.as_fd()))
            .map_err(io::Error::other)?;
        (marked, stream)
    };
    if unsafe { libc::close(marked) } < 0 {
        return Err(io::Error::last_os_error());
    }
    launch::inheritable(stream.as_fd(), true)?;
    // SAFETY: fresh single-threaded exec wrapper; the client and its authority
    // duplicate have been dropped. Leave unrelated FDs and markers alone.
    unsafe {
        std::env::remove_var(AUTHORITY_ENV);
        std::env::set_var("LIBSEAT_BACKEND", "seatd");
        std::env::set_var("SEATD_FD", stream.as_raw_fd().to_string());
    }
    Err(seat_wrapper::exec(&args.command))
}
