use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::{
    net::{UnixDatagram, UnixStream},
    process::CommandExt,
};
use std::process::{Command, Stdio};

const AUTHORITY: &str = "SEAT_CONTEXTD_AUTHORITY_FD";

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

fn command(script: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_without-seat"));
    cmd.args(["--", "sh", "-ec", script])
        .env_remove(AUTHORITY)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    cmd
}

fn preserve(src: RawFd, dst: RawFd) -> io::Result<()> {
    if unsafe { libc::dup2(src, dst) } < 0 || unsafe { libc::fcntl(dst, libc::F_SETFD, 0) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[test]
fn only_drops_marked_stream() {
    for marked in [false, true] {
        let (mut reader, writer) = pipe();
        let (authority, _peer) = UnixStream::pair().unwrap();
        let (unrelated, _other_peer) = UnixStream::pair().unwrap();
        let w = writer.as_raw_fd();
        let a = authority.as_raw_fd();
        let u = unrelated.as_raw_fd();
        let mut cmd = command(concat!(
            "test \"$NOTIFY_FD\" = 9; test -z \"${SEAT_CONTEXTD_AUTHORITY_FD+x}\"; ",
            "test \"$SEATD_FD\" = 71; test \"$LIBSEAT_BACKEND\" = seatd; test \"$SEATD_SOCK\" = ignored; ",
            "test -S /proc/self/fd/71; ",
            "if test \"$MARKED\" = yes; then test ! -e /proc/self/fd/70; else test -S /proc/self/fd/70; fi; ",
            "printf '\\n' >&9"
        ));
        cmd.env("NOTIFY_FD", "9")
            .env("SEATD_FD", "71")
            .env("SEATD_SOCK", "ignored")
            .env("LIBSEAT_BACKEND", "seatd")
            .env("MARKED", if marked { "yes" } else { "no" });
        if marked {
            cmd.env(AUTHORITY, "70");
        }
        unsafe {
            cmd.pre_exec(move || {
                preserve(a, 70)?;
                preserve(u, 71)?;
                preserve(w, 9)
            });
        }
        let output = cmd.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        drop(writer);
        let mut greeting = String::new();
        reader.read_to_string(&mut greeting).unwrap();
        assert_eq!(greeting, "\n");
    }
}

#[test]
fn rejects_invalid_authority() {
    let (_reader, writer) = pipe();
    let (datagram, _peer) = UnixDatagram::pair().unwrap();
    let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    for (marker, fd) in [
        ("", None),
        ("+70", None),
        ("070", None),
        ("-1", None),
        ("2", None),
        ("70", None),
        ("70", Some(writer.as_raw_fd())),
        ("70", Some(datagram.as_raw_fd())),
        ("70", Some(tcp.as_raw_fd())),
    ] {
        let mut cmd = command("exit 90");
        cmd.env(AUTHORITY, marker);
        unsafe {
            cmd.pre_exec(move || {
                if let Some(fd) = fd {
                    preserve(fd, 70)?;
                } else {
                    libc::close(70);
                }
                Ok(())
            });
        }
        let output = cmd.output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{marker:?}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("invalid SEAT_CONTEXTD_AUTHORITY_FD")
        );
    }
}
