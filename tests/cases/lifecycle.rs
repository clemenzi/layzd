use crate::common::*;
use nix::sys::signal::Signal;
use std::{
    fs,
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::fs::PermissionsExt,
    path::Path,
    thread,
    time::{Duration, Instant},
};

#[test]
fn cold_and_warm_proxy_support_binary_payload_backpressure_half_close_and_reset() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 0", &[("START_GATE", "1")]));
    let mut daemon = dir.ready_daemon();
    assert!(dir.events("echo").is_empty());
    let mut stream = connection(public);
    stream.write_all(b"first request\0").unwrap();
    let ready = dir.event("echo", "start ");
    let target: u16 = ready.split_whitespace().last().unwrap().parse().unwrap();
    absent(target);
    dir.touch("echo", "start-release");
    let mut initial = [0; 14];
    stream.read_exact(&mut initial).unwrap();
    assert_eq!(&initial, b"first request\0");
    let mut warm = connection(public);
    round_trip(&mut warm, b"same generation");
    let reset = connection(public);
    socket2::SockRef::from(&reset)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(reset);
    assert_eq!(dir.count("echo", "start "), 1);

    let data: Vec<u8> = (0..5_000_000).map(|i| (i % 251) as u8).collect();
    let mut writer = stream.try_clone().unwrap();
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            writer.write_all(&data).unwrap();
            writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut received = Vec::new();
        stream.read_to_end(&mut received).unwrap();
        writer.join().unwrap();
        assert_eq!(&received[..data.len()], data);
        assert_eq!(&received[data.len()..], b"EOF");
    });
    drop(warm);
    daemon.log("echo: stopped generation 1");
    assert_eq!(dir.count("echo", "start "), 1);
    absent(target);
    round_trip(&mut connection(public), b"wake again");
    daemon.log("echo: started generation 2");
    assert!(daemon.shutdown().success());
}

#[test]
fn ipc_acknowledgement_idempotence_and_independent_locks() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 0", &[]));
    let mut daemon = dir.ready_daemon();
    let mut client = connection(public);
    round_trip(&mut client, b"hold");
    let path = dir.event("echo", "ipc ");
    let path = Path::new(&path);
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );

    let mut first = ipc(path);
    let mut second = ipc(path);
    let mut idle = ipc(path);
    ipc_command(&mut first, b"BUSY\n", b"OK\n");
    ipc_command(&mut first, b"BUSY\n", b"OK\n");
    ipc_command(&mut second, b"BUSY\n", b"OK\n");
    ipc_command(&mut idle, b"bogus\n", b"ERR\n");
    ipc_command(&mut idle, b"this line exceeds the limit\n", b"ERR\n");
    let mut idle = ipc(path);
    ipc_command(&mut idle, b"IDLE\n", b"OK\n");
    ipc_command(&mut idle, b"IDLE\n", b"OK\n");

    client.shutdown(Shutdown::Write).unwrap();
    let mut eof = Vec::new();
    client.read_to_end(&mut eof).unwrap();
    assert_eq!(eof, b"EOF");
    ipc_command(&mut first, b"IDLE\n", b"OK\n");
    ipc_command(&mut first, b"IDLE\n", b"OK\n");
    ipc_command(&mut second, b"BUSY\n", b"OK\n");
    drop(second);
    daemon.log("echo: stopped generation 1");
    assert!(!path.exists());
    assert!(!path.parent().unwrap().exists());
    // The old peers are generation-scoped even while the application still holds their FDs.
    let mut fresh = connection(public);
    round_trip(&mut fresh, b"fresh");
    let new_path = wait(|| {
        dir.events("echo")
            .iter()
            .filter_map(|line| line.strip_prefix("ipc "))
            .nth(1)
            .map(str::to_owned)
    });
    assert_ne!(Path::new(&new_path), path);
    let mut busy = ipc(&new_path);
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");
    assert_eq!(first.read(&mut [0]).unwrap(), 0);
    assert!(daemon.shutdown().success());
    assert!(!Path::new(&new_path).exists());
}

#[test]
fn idle_deadline_is_cancelled_by_new_client_and_armed_after_it_closes() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 1", &[]));
    let mut daemon = dir.ready_daemon();
    let mut first = connection(public);
    round_trip(&mut first, b"one");
    first.shutdown(Shutdown::Write).unwrap();
    first.read_to_end(&mut Vec::new()).unwrap();

    let mut next = connection(public);
    round_trip(&mut next, b"two");
    let end = Instant::now() + Duration::from_millis(1150);
    while Instant::now() < end {
        thread::park_timeout(end.saturating_duration_since(Instant::now()));
    }
    round_trip(&mut next, b"still active after the original idle deadline");
    assert_eq!(dir.count("echo", "start "), 1);
    let closed_at = Instant::now();
    drop(next);
    daemon.log("echo: stopped generation 1");
    assert!(closed_at.elapsed() >= Duration::from_secs(1));
    assert!(daemon.shutdown().success());
}

#[test]
fn fixed_and_dynamic_targets_use_the_expected_ports() {
    let dir = TestDir::new();
    let legacy = port();
    let fixed = port();
    let first = port();
    let second = port();
    dir.write(
        &(dir.service(
            "legacy",
            legacy,
            &format!("target = {fixed}"),
            &[("LEGACY_PORT", &fixed.to_string())],
        ) + &dir.service("dynamic_a", first, "", &[])
            + &dir.service("dynamic_b", second, "", &[])),
    );
    let mut daemon = dir.ready_daemon();
    assert!(dir.events("legacy").is_empty());
    assert!(dir.events("dynamic_a").is_empty());
    assert!(dir.events("dynamic_b").is_empty());
    let mut a = connection(first);
    let mut b = connection(second);
    round_trip(&mut connection(legacy), b"legacy");
    round_trip(&mut a, b"a");
    round_trip(&mut b, b"b");
    let a = dir.event("dynamic_a", "ready ");
    let b = dir.event("dynamic_b", "ready ");
    assert_ne!(a, b);
    assert_ne!(a, fixed.to_string());
    assert_ne!(b, fixed.to_string());
    assert_eq!(dir.event("legacy", "ready "), fixed.to_string());
    assert!(daemon.shutdown().success());
}

#[test]
fn occupied_target_fails_without_adopting_foreign_listener() {
    let held = TcpListener::bind((HOST, 0)).unwrap();
    held.set_nonblocking(true).unwrap();
    let fixed = held.local_addr().unwrap().port();
    let public = port();
    let dir = TestDir::new();
    dir.write(&dir.service("echo", public, &format!("target = {fixed}"), &[]));
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(public));
    daemon.log("backend port unavailable");
    assert_eq!(
        held.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(dir.events("echo").is_empty());
    drop(held);
    round_trip(&mut connection(public), b"new demand");
    assert!(daemon.shutdown().success());
}

#[test]
fn unexpectedly_exited_backend_cancels_relays_and_waits_for_new_demand() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "", &[]));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"alive");
    let start = dir.event("echo", "start ");
    let pid = start.split_whitespace().next().unwrap().parse().unwrap();
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), Signal::SIGKILL).unwrap();
    daemon.log("echo: generation 1 exited while running");
    closed(&mut stream);
    daemon.log("echo: stopped generation 1");
    assert_eq!(dir.count("echo", "start "), 1);
    round_trip(&mut connection(public), b"new generation");
    assert!(daemon.shutdown().success());
}

#[test]
fn spawn_error_and_early_exit_release_pending_clients() {
    let dir = TestDir::new();
    let bad = port();
    let crash = port();
    dir.write(
        &(format!("[services.bad]\nport = {bad}\ncommand = [\"/no/such/executable\"]\n")
            + &dir.service("crash", crash, "", &[("CRASH", "1")])),
    );
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(bad));
    daemon.log("bad: could not start backend");
    closed(&mut connection(crash));
    daemon.log("backend exited before readiness");
    daemon.log("crash: stopped generation 1");
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_work_is_not_adopted_after_daemon_restart() {
    let dir = TestDir::new();
    let public = port();
    let target = port();
    dir.write(&dir.service("echo", public, &format!("target = {target}"), &[]));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"started before kill");
    let start = dir.event("echo", "start ");
    let pid = start.split_whitespace().next().unwrap().parse().unwrap();
    let path = dir.event("echo", "ipc ");
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());
    assert!(TcpStream::connect((HOST, target)).is_ok());
    let mut restarted = dir.ready_daemon();
    closed(&mut connection(public));
    restarted.log("backend port unavailable");
    assert_eq!(dir.count("echo", "start "), 1);
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), Signal::SIGTERM).unwrap();
    wait(|| TcpStream::connect((HOST, target)).is_err().then_some(()));
    assert!(restarted.shutdown().success());
    fs::remove_dir_all(Path::new(&path).parent().unwrap()).unwrap();
}
