//! Opt-in integration test with an explicitly supplied C libseat build.
use async_io::Async;
use dev_broker::{broker::Broker, permit::Permit, resources::Resources};
use futures_lite::io::AsyncReadExt;
use server_execution::{Effects, timeout};
use std::{
    env,
    os::{
        fd::AsRawFd,
        unix::{net::UnixStream, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

struct Probe(Child);

impl Drop for Probe {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn build_path(var: &str) -> PathBuf {
    let path = PathBuf::from(env::var_os(var).unwrap_or_else(|| panic!("set {var}")));
    assert!(path.is_absolute(), "{var} must be an absolute path");
    path.canonicalize().unwrap()
}

#[server_execution::test]
#[ignore = "requires explicit SGLOGIN_LIBSEAT_INCLUDE and SGLOGIN_LIBSEAT_LIBRARY paths"]
async fn libseat_sees_initial_and_delayed_enable() {
    assert_eq!(
        unsafe { libc::geteuid() },
        0,
        "run in a disposable user namespace with mapped UID 0"
    );
    let include = build_path("SGLOGIN_LIBSEAT_INCLUDE");
    let library = build_path("SGLOGIN_LIBSEAT_LIBRARY");
    let tmp = tempfile::tempdir().unwrap();
    let program = tmp.path().join("libseat-probe");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/libseat_initial_enable.c");
    assert!(
        Command::new(env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-I"])
            .arg(include)
            .arg(source)
            .arg(&library)
            .arg("-o")
            .arg(&program)
            .status()
            .unwrap()
            .success()
    );

    let (broker, control, _events) = Broker::new(
        "seat-test".into(),
        false,
        false,
        Arc::new(Resources::new(4).unwrap()),
        Arc::new(Effects::new(2).unwrap()),
    );
    let executor = async_executor::Executor::new();
    let driver = executor.spawn(broker.run());
    executor
        .run(async {
            timeout(Duration::from_secs(10), async {
                for inactive in [false, true] {
                    let (server, client) = UnixStream::pair().unwrap();
                    let seat = control
                        .add_connection(server.into(), (!inactive).then(Permit::new))
                        .await
                        .unwrap();
                    let fd = client.as_raw_fd();
                    let mut command = Command::new(&program);
                    command
                        .arg(if inactive { "inactive" } else { "active" })
                        .env_clear()
                        .env("LD_LIBRARY_PATH", library.parent().unwrap())
                        .env("LIBSEAT_BACKEND", "seatd")
                        .env("SEATD_FD", fd.to_string())
                        .stdin(Stdio::null())
                        .stdout(Stdio::piped());
                    // Only the disposable stream crosses exec, not the server
                    // socket or any host seat/VT credentials.
                    unsafe {
                        command.pre_exec(move || {
                            if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                                return Err(std::io::Error::last_os_error());
                            }
                            Ok(())
                        });
                    }
                    let mut probe = Probe(command.spawn().unwrap());
                    drop(client);
                    let mut status = Async::new(probe.0.stdout.take().unwrap()).unwrap();
                    let mut marker = [0];
                    if inactive {
                        status.read_exact(&mut marker).await.unwrap();
                        assert_eq!(marker, *b"I");
                        control
                            .allow_connections(vec![seat.key], Permit::new())
                            .await
                            .unwrap();
                    }
                    status.read_exact(&mut marker).await.unwrap();
                    assert_eq!(marker, *b"D");
                    assert!(probe.0.wait().unwrap().success());
                }
                control.shutdown().await.unwrap();
                driver.await.unwrap();
            })
            .await
            .unwrap();
        })
        .await;
}
