use clap::Parser;
use seat_context::AUTHORITY_ENV;
use std::{ffi::OsString, io, mem::size_of, os::fd::RawFd};

#[derive(Parser)]
#[command(
    version,
    about = "Drop the marked seat authority FD and exec (not a sandbox)"
)]
struct Args {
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
    if let Some(value) = std::env::var_os(AUTHORITY_ENV) {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid SEAT_CONTEXTD_AUTHORITY_FD: expected an open Unix stream FD above stdio",
            )
        };
        let value = value.to_str().ok_or_else(invalid)?;
        let fd = value.parse::<RawFd>().map_err(|_| invalid())?;
        if fd <= 2 || fd.to_string() != value {
            return Err(invalid());
        }
        for (option, expected) in [
            (libc::SO_TYPE, libc::SOCK_STREAM),
            (libc::SO_DOMAIN, libc::AF_UNIX),
        ] {
            let mut actual = 0i32;
            let mut len = size_of::<i32>() as libc::socklen_t;
            let result = unsafe {
                libc::getsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    option,
                    (&mut actual as *mut i32).cast(),
                    &mut len,
                )
            };
            if result < 0 || len as usize != size_of::<i32>() || actual != expected {
                return Err(invalid());
            }
        }
        // No other thread can reuse the validated number. Do not close any
        // unrelated FD, including readiness, or mutate its environment marker.
        unsafe {
            if libc::close(fd) < 0 {
                return Err(io::Error::last_os_error());
            }
            std::env::remove_var(AUTHORITY_ENV);
        }
    }
    Err(seat_wrapper::exec(&args.command))
}
