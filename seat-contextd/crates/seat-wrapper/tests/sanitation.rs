use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::{net::UnixStream, process::CommandExt};
use std::process::{Command, Stdio};

fn pipe() -> (std::fs::File, OwnedFd) {
    let mut fds = [-1; 2];
    assert_eq!(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
    unsafe {
        (
            std::fs::File::from_raw_fd(fds[0]),
            OwnedFd::from_raw_fd(fds[1]),
        )
    }
}

#[test]
fn preserves_explicit_readiness_pipe_but_not_seat_stream() {
    let (mut reader, writer) = pipe();
    let (authority, _peer) = UnixStream::pair().unwrap();
    let w = writer.as_raw_fd();
    let a = authority.as_raw_fd();
    let mut command = Command::new(env!("CARGO_BIN_EXE_without-seat"));
    command
        .args([
            "--keep-notify-fd",
            "--",
            "sh",
            "-ec",
            concat!(
                "test \"$NOTIFY_FD\" = 9; test -z \"${SEAT_CONTEXTD_AUTHORITY_FD+x}\"; ",
                "test -z \"${SEATD_FD+x}\"; test -z \"${LIBSEAT_BACKEND+x}\"; ",
                "test ! -e /proc/self/fd/70; printf '\\n' >&9"
            ),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("NOTIFY_FD", "9")
        .env("SEAT_CONTEXTD_AUTHORITY_FD", "70")
        .env("SEATD_FD", "70")
        .env("LIBSEAT_BACKEND", "seat-contextd");
    unsafe {
        command.pre_exec(move || {
            if libc::dup2(a, 70) < 0 || libc::dup2(w, 9) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // If pipe2 allocated fd 9 itself, dup2 was a no-op.
            if libc::fcntl(9, libc::F_SETFD, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    drop(writer);
    let mut greeting = String::new();
    reader.read_to_string(&mut greeting).unwrap();
    assert_eq!(greeting, "\n");
}

#[test]
fn rejects_socket_disguised_as_readiness_pipe() {
    let (socket, _peer) = UnixStream::pair().unwrap();
    let s = socket.as_raw_fd();
    let mut command = Command::new(env!("CARGO_BIN_EXE_without-seat"));
    command
        .args(["--keep-notify-fd", "--", "true"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("NOTIFY_FD", "70");
    unsafe {
        command.pre_exec(move || {
            if libc::dup2(s, 70) < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid NOTIFY_FD pipe"));
}
