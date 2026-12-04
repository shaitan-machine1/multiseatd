//! Disposable private-bus acceptance probe. Never discovers production services.
use seat_context::{
    AUTHORITY_ENV, Client, ContextId, ErrorKind, authority_from_environment, launch,
};
use std::{
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, FromRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    process::{Command, Stdio},
    time::{Duration, Instant},
};
fn main() {
    if let Err(error) = run() {
        eprintln!("contract-probe: {error}");
        std::process::exit(1);
    }
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("expected MODE EXPLICIT_PRIVATE_BUS_ADDRESS".into());
    }
    let mode = &args[1];
    let address = &args[2];
    if !address.starts_with("unix:path=/fixture/")
        && !(address.starts_with("unix:path=/tmp/seat-contextd-private.")
            && address.ends_with("/bus.sock"))
    {
        return Err("refusing non-fixture bus address".into());
    }
    if mode == "authority" {
        let original = std::env::var(AUTHORITY_ENV)?;
        let a = authority_from_environment()?;
        let b = authority_from_environment()?;
        assert_eq!(std::env::var(AUTHORITY_ENV)?, original);
        let raw: i32 = original.parse()?;
        assert_ne!(
            unsafe { libc::fcntl(raw, libc::F_GETFD) } & libc::FD_CLOEXEC,
            0
        );
        drop(a);
        drop(b);
        assert!(unsafe { libc::fcntl(raw, libc::F_GETFD) } >= 0);
        return Ok(());
    }
    let client = Client::for_address(address, Duration::from_secs(3))?;
    if mode == "master" {
        let context = client.open_context("seat-master-fixture", 0)?;
        let text = context.id.to_string();
        use nix::sys::socket::{ControlMessage, MsgFlags, sendmsg};
        sendmsg::<()>(
            1,
            &[io::IoSlice::new(text.as_bytes())],
            &[ControlMessage::ScmRights(&[context.as_fd().as_raw_fd()])],
            MsgFlags::MSG_NOSIGNAL,
            None,
        )?;
        let mut byte = [0];
        io::stdin().read_exact(&mut byte)?;
        return Ok(());
    }
    if mode != "check" {
        return Err("unknown fixture mode".into());
    }
    assert!(client.list_contexts()?.is_empty());
    // This standalone probe is single-threaded. A forked child must reject the
    // inherited bus object before touching libdbus, and exit without dropping it.
    assert_eq!(std::fs::read_dir("/proc/self/task")?.count(), 1);
    let child = unsafe { libc::fork() };
    if child < 0 {
        return Err(io::Error::last_os_error().into());
    }
    if child == 0 {
        let rejected = client.poll_fd().is_err()
            && client.dispatch().is_err()
            && client.verify_owner().is_err();
        unsafe {
            libc::_exit(if rejected { 0 } else { 1 });
        }
    }
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
    assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
    assert!(client.list_contexts()?.is_empty());
    let context = client.open_context("seat/empty:空", 0)?;
    let duplicate = context.as_fd().try_clone_to_owned()?;
    assert_ne!(
        unsafe { libc::fcntl(context.as_fd().as_raw_fd(), libc::F_GETFD) } & libc::FD_CLOEXEC,
        0
    );
    let facts = client.get_context(context.id)?;
    assert_eq!(facts.seat, "seat/empty:空");
    assert_eq!(facts.vt, 0);
    assert_eq!(facts.master_pid, std::process::id());
    assert!(!facts.active && !facts.effective);
    assert_eq!(
        client.get_context_by_master_pid(&facts.seat, facts.master_pid, facts.master_start_time)?,
        facts
    );
    assert_eq!(
        client.get_seat_metadata(context.id)?,
        (facts.seat.clone(), 0)
    );
    client.activate_context(context.id)?;
    assert!(client.get_context(context.id)?.effective);
    assert_eq!(
        client.activate_context(context.id).unwrap_err().name(),
        Some(ErrorKind::Busy.name())
    );
    assert_eq!(
        client.move_to_foreground(context.id).unwrap_err().name(),
        Some(ErrorKind::InvalidArgument.name())
    );
    let other = client.open_context(&facts.seat, 0)?;
    assert_eq!(
        client
            .get_context_by_master_pid(&facts.seat, facts.master_pid, facts.master_start_time)
            .unwrap_err()
            .name(),
        Some(ErrorKind::AmbiguousContext.name())
    );
    assert_eq!(
        client.activate_context(other.id).unwrap_err().name(),
        Some(ErrorKind::Busy.name())
    );
    client.deactivate_context(context.id)?;
    client.activate_context(other.id)?;
    // Inheritance is explicit for this trusted exec fixture, not ordinary apps.
    launch::inheritable(context.as_fd(), true)?;
    let inherited = Command::new(std::env::current_exe()?)
        .args(["authority", address])
        .env(AUTHORITY_ENV, context.as_fd().as_raw_fd().to_string())
        .status()?;
    launch::inheritable(context.as_fd(), false)?;
    assert!(inherited.success());
    let denied = client
        .open_service("unconfigured-fixture", &[], context.as_fd())
        .unwrap_err();
    // The mount-isolated fixture has protected root-owned manifest ancestors;
    // the userns-only fallback deliberately has no usable manifest directory.
    let expected = if address.starts_with("unix:path=/fixture/") {
        ErrorKind::NotFound // protected manifest directory was actually usable
    } else {
        ErrorKind::NotAuthorized // userns fallback has no protected root tree
    };
    assert_eq!(denied.name(), Some(expected.name()));
    client.close_context_by_id(context.id)?;
    assert_eq!(
        client
            .open_service("unconfigured-fixture", &[], duplicate.as_fd())
            .unwrap_err()
            .name(),
        Some(ErrorKind::NotAuthorized.name())
    );
    assert_eq!(
        client.get_context(context.id).unwrap_err().name(),
        Some(ErrorKind::NotFound.name())
    );
    drop(context);
    drop(duplicate);
    client.close_context_by_id(other.id)?;
    drop(other);
    let (parent, child_socket) = UnixStream::pair()?;
    parent.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut child = Command::new(std::env::current_exe()?)
        .args(["master", address])
        .stdin(Stdio::piped())
        .stdout(Stdio::from(OwnedFd::from(child_socket)))
        .spawn()?;
    let mut bytes = [0; 36];
    let mut iov = [io::IoSliceMut::new(&mut bytes)];
    let mut control = nix::cmsg_space!([i32; 1]);
    use nix::sys::socket::{ControlMessageOwned, MsgFlags, recvmsg};
    let message = recvmsg::<()>(
        parent.as_raw_fd(),
        &mut iov,
        Some(&mut control),
        MsgFlags::MSG_CMSG_CLOEXEC,
    )?;
    assert_eq!(message.bytes, 36);
    let mut received = Vec::new();
    for item in message.cmsgs()? {
        if let ControlMessageOwned::ScmRights(rights) = item {
            for raw in rights {
                received.push(unsafe { OwnedFd::from_raw_fd(raw) });
            }
        }
    }
    assert_eq!(received.len(), 1);
    let child_context: ContextId = std::str::from_utf8(&bytes)?.parse()?;
    let child_facts = client.get_context(child_context)?;
    assert_eq!(child_facts.master_pid, child.id());
    child.stdin.take().unwrap().write_all(b"x")?;
    assert!(child.wait()?.success());
    // Retained authority cannot extend the immutable creating master's lifetime.
    assert_eq!(
        client
            .get_context_by_master_pid(
                &child_facts.seat,
                child_facts.master_pid,
                child_facts.master_start_time
            )
            .unwrap_err()
            .name(),
        Some(ErrorKind::NotFound.name())
    );
    drop(received);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !client.list_contexts()?.is_empty() {
        if Instant::now() >= deadline {
            return Err("dead-master cleanup did not complete".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // New contexts are not accidentally bound to retired authority identities.
    let fresh = client.open_context("seat-final-close", 0)?;
    let id = fresh.id;
    drop(fresh);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if client.get_context(id).is_err() {
            break;
        }
        if Instant::now() >= deadline {
            return Err("final authority close did not invalidate".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(client.poll_state()?.buffered);
    client.dispatch()?;
    assert!(!client.poll_state()?.buffered);
    println!("private native context/master/authority/affinity/reader contract passed");
    Ok(())
}
