use crate::common::*;
use nix::sys::signal::Signal;
use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

fn configuration(dir: &TestDir, services: &str) -> PathBuf {
    let path = dir.service_dir("status").join("socket");
    dir.write(&format!(
        "status_socket = {:?}\n{services}",
        path.to_str().unwrap()
    ));
    path
}

fn request(path: &Path, command: &[u8]) -> String {
    let mut peer = ipc(path);
    peer.write_all(command).unwrap();
    let mut response = String::new();
    BufReader::new(peer).read_line(&mut response).unwrap();
    response
}

fn snapshot(path: &Path, name: &str) -> String {
    let response = request(path, b"STATUS 1\n");
    assert!(response.starts_with("{\"version\":1,\"services\":["));
    assert!(response.ends_with("]}\n"));
    let prefix = format!("{{\"name\":\"{name}\",");
    let start = response.find(&prefix).unwrap();
    let record = &response[start..];
    record[..=record.find('}').unwrap()].to_owned()
}

fn field<'a>(record: &'a str, key: &str) -> &'a str {
    record
        .split_once(&format!("\"{key}\":"))
        .unwrap()
        .1
        .split([',', '}'])
        .next()
        .unwrap()
}

#[test]
fn lifecycle_counts_and_idle_deadline_are_read_only() {
    let dir = TestDir::new();
    let public = port();
    let health = format!(
        "healthcheck = [\"env\", \"LAZYD_FIXTURE=health\", {}",
        &fixture_command()[1..]
    );
    let service = dir.service(
        "echo",
        public,
        &format!(
            "idle = 1\nhealthcheck_interval = 60\n{}\n{health}",
            custom_stop()
        ),
        &[
            ("START_GATE", "1"),
            ("STOP_GATE", "1"),
            ("SECRET", "secret-123"),
        ],
    );
    dir.touch("echo", "healthy");
    let path = configuration(&dir, &service);
    let mut daemon = dir.ready_daemon();
    assert_eq!(
        fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let stopped = "{\"name\":\"echo\",\"state\":\"stopped\",\"backend_port\":null,\"managed_pid\":null,\"active_clients\":0,\"queued_clients\":0,\"busy_locks\":0,\"dependency_references\":0,\"idle_remaining_ms\":null,\"cooldown_remaining_ms\":null,\"last_failure\":null}";
    assert_eq!(snapshot(&path, "echo"), stopped);
    assert!(dir.events("echo").is_empty());

    let mut first = connection(public);
    let mut second = connection(public);
    let started = dir.event("echo", "start ");
    let (pid, target) = started.split_once(' ').unwrap();
    let starting = wait(|| {
        let record = snapshot(&path, "echo");
        (field(&record, "queued_clients") == "2").then_some(record)
    });
    assert_eq!(field(&starting, "state"), "\"starting\"");
    assert_eq!(field(&starting, "managed_pid"), pid);
    assert_eq!(field(&starting, "backend_port"), target);
    assert_eq!(field(&starting, "active_clients"), "0");
    let mut lock = ipc(dir.event("echo", "ipc "));
    ipc_command(&mut lock, b"BUSY\n", b"OK\n");
    assert_eq!(field(&snapshot(&path, "echo"), "busy_locks"), "1");

    dir.touch("echo", "start-release");
    round_trip(&mut first, b"first");
    round_trip(&mut second, b"second");
    let running = snapshot(&path, "echo");
    assert_eq!(field(&running, "state"), "\"running\"");
    assert_eq!(field(&running, "managed_pid"), pid);
    assert_eq!(field(&running, "backend_port"), target);
    assert_eq!(field(&running, "queued_clients"), "0");
    assert_eq!(field(&running, "active_clients"), "2");
    assert_eq!(field(&running, "busy_locks"), "1");
    assert_eq!(field(&running, "idle_remaining_ms"), "null");
    assert!(!running.contains("secret-123"));
    drop((first, second));
    let busy = wait(|| {
        let record = snapshot(&path, "echo");
        (field(&record, "active_clients") == "0").then_some(record)
    });
    assert_eq!(field(&busy, "busy_locks"), "1");
    assert_eq!(field(&busy, "idle_remaining_ms"), "null");
    assert_eq!(dir.count("echo", "health "), 1);

    ipc_command(&mut lock, b"IDLE\n", b"OK\n");
    let idle = snapshot(&path, "echo");
    assert_eq!(field(&idle, "busy_locks"), "0");
    let remaining: u64 = field(&idle, "idle_remaining_ms").parse().unwrap();
    assert!(remaining <= 1000 && remaining > 0);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let record = snapshot(&path, "echo");
        if field(&record, "state") == "\"stopping\"" {
            assert_eq!(field(&record, "idle_remaining_ms"), "null");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "status queries extended idle deadline"
        );
        assert!(field(&record, "idle_remaining_ms").parse::<u64>().unwrap() <= remaining);
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(dir.count("echo", "health "), 1);
    let mut queued = connection(public);
    wait(|| (field(&snapshot(&path, "echo"), "queued_clients") == "1").then_some(()));
    dir.touch("echo", "stop-release");
    round_trip(&mut queued, b"next generation");
    drop(queued);
    daemon.log("echo: stopped generation 2");
    assert_eq!(snapshot(&path, "echo"), stopped);
    assert_eq!(dir.count("echo", "start "), 2);
    assert!(daemon.shutdown().success());
    assert!(!path.exists());
}

#[test]
fn snapshots_report_all_services_and_sanitized_failures() {
    let dir = TestDir::new();
    let public = port();
    let bad = port();
    let services = dir.service("other", public, "", &[])
        + &format!(
            "[services.bad]\nport = {bad}\ncommand = [\"/nonexistent/secret-command\", \"secret-argument\"]\nenv = {{ TOKEN = \"secret-token\" }}\n"
        );
    let path = configuration(&dir, &services);
    let mut daemon = dir.ready_daemon();
    let all = request(&path, b"STATUS 1\n");
    assert!(all.contains("\"name\":\"bad\""));
    assert!(all.contains("\"name\":\"other\""));
    closed(&mut connection(bad));
    daemon.log("bad: could not start backend");
    let failed = snapshot(&path, "bad");
    assert_eq!(field(&failed, "state"), "\"stopped\"");
    assert_eq!(field(&failed, "last_failure"), "\"start_failed\"");
    assert!(!request(&path, b"STATUS 1\n").contains("secret"));
    assert!(dir.events("other").is_empty());
    assert!(daemon.shutdown().success());
}

#[test]
fn malformed_and_slow_peers_are_bounded_without_blocking_tcp() {
    let dir = TestDir::new();
    let public = port();
    let path = configuration(&dir, &dir.service("echo", public, "", &[]));
    let mut daemon = dir.ready_daemon();
    let error = "{\"version\":1,\"error\":\"invalid_request\"}\n";
    assert_eq!(request(&path, b"BUSY\n"), error);
    assert_eq!(request(&path, b"STATUS 2\n"), error);
    assert_eq!(request(&path, b"STATUS 111111111111111111111\n"), error);
    assert!(dir.events("echo").is_empty());

    let mut slow = Vec::new();
    for _ in 0..24 {
        let peer = ipc(&path);
        peer.set_nonblocking(true).unwrap();
        slow.push(peer);
    }
    // At least the excess eight peers must be dropped before the two-second
    // deadline for admitted peers. TCP forwarding must remain responsive.
    let start = Instant::now();
    round_trip(&mut connection(public), b"not blocked by status peers");
    loop {
        slow.retain_mut(|peer| match peer.read(&mut [0]) {
            Ok(0) => false,
            Err(error) if error.kind() == ErrorKind::WouldBlock => true,
            Err(error) if error.kind() == ErrorKind::ConnectionReset => false,
            result => panic!("unexpected status peer response: {result:?}"),
        });
        if slow.len() <= 16 {
            break;
        }
        assert!(start.elapsed() < Duration::from_millis(1500));
        thread::sleep(Duration::from_millis(10));
    }
    wait(|| {
        slow.retain_mut(|peer| match peer.read(&mut [0]) {
            Ok(0) => false,
            Err(error) if error.kind() == ErrorKind::WouldBlock => true,
            Err(error) if error.kind() == ErrorKind::ConnectionReset => false,
            result => panic!("unexpected status peer response: {result:?}"),
        });
        slow.is_empty().then_some(())
    });
    assert_eq!(field(&snapshot(&path, "echo"), "state"), "\"running\"");
    assert!(daemon.shutdown().success());
}

#[test]
fn socket_cleanup_and_stale_restart_preserve_live_listener() {
    let dir = TestDir::new();
    let path = configuration(&dir, "[services]\n");
    let mut daemon = dir.ready_daemon();
    let empty = "{\"version\":1,\"services\":[]}\n";
    assert_eq!(request(&path, b"STATUS 1\n"), empty);
    // Use a separate config directory so the runtime lock does not mask
    // the independent status socket lock.
    let other_dir = TestDir::new();
    other_dir.write(&format!(
        "status_socket = {:?}\n[services]\n",
        path.to_str().unwrap()
    ));
    let mut duplicate = other_dir.daemon();
    duplicate.log("status directory already in use");
    assert!(!duplicate.exit().success());
    assert_eq!(request(&path, b"STATUS 1\n"), empty);
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());
    assert!(path.exists());
    let mut restarted = dir.ready_daemon();
    assert_eq!(request(&path, b"STATUS 1\n"), empty);
    assert!(restarted.shutdown().success());
    assert!(!path.exists());

    let foreign = UnixListener::bind(&path).unwrap();
    let mut daemon = dir.daemon();
    daemon.log("status socket is already in use");
    assert!(!daemon.exit().success());
    assert!(path.exists());
    drop(foreign);
    let mut daemon = dir.ready_daemon();
    assert!(daemon.shutdown().success());
}

#[test]
fn unsafe_socket_paths_are_rejected_without_removing_files() {
    let dir = TestDir::new();
    let path = configuration(&dir, "[services]\n");
    let parent = path.parent().unwrap();
    fs::create_dir(parent).unwrap();
    fs::set_permissions(parent, fs::Permissions::from_mode(0o755)).unwrap();
    let mut daemon = dir.daemon();
    daemon.log("status socket directory must be user-owned");
    assert!(!daemon.exit().success());
    fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(&path, "do not remove").unwrap();
    let mut daemon = dir.daemon();
    daemon.log("status socket path is not a user-owned socket");
    assert!(!daemon.exit().success());
    assert_eq!(fs::read_to_string(&path).unwrap(), "do not remove");
    fs::remove_file(&path).unwrap();
    let file = parent.join("keep");
    fs::write(&file, "keep me").unwrap();
    symlink(&file, &path).unwrap();
    let mut daemon = dir.daemon();
    daemon.log("status socket path is not a user-owned socket");
    assert!(!daemon.exit().success());
    assert_eq!(fs::read_to_string(&file).unwrap(), "keep me");
}

#[test]
fn exited_backends_and_cleanup_failure_have_distinct_status() {
    let dir = TestDir::new();
    let exited = port();
    let failed = port();
    let services = dir.service("exited", exited, "", &[])
        + &dir.service(
            "failed",
            failed,
            &format!("idle = 0\n{}", custom_stop()),
            &[("STOP_FAIL", "1")],
        );
    let path = configuration(&dir, &services);
    let mut daemon = dir.ready_daemon();
    let mut client = connection(exited);
    round_trip(&mut client, b"started");
    let started = dir.event("exited", "start ");
    let pid = started.split_once(' ').unwrap().0.parse().unwrap();
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), Signal::SIGKILL).unwrap();
    closed(&mut client);
    daemon.log("exited: stopped generation 1");
    let record = snapshot(&path, "exited");
    assert_eq!(field(&record, "state"), "\"stopped\"");
    assert_eq!(field(&record, "last_failure"), "\"backend_exited\"");
    round_trip(&mut connection(failed), b"start before cleanup failure");
    daemon.log("failed: cleanup failed");
    let record = snapshot(&path, "failed");
    assert_eq!(field(&record, "state"), "\"failed\"");
    assert_eq!(field(&record, "last_failure"), "\"cleanup_failed\"");
    closed(&mut connection(failed));
    assert!(!daemon.shutdown().success());
}

#[test]
fn status_configuration_is_bounded_and_optional() {
    let dir = TestDir::new();
    dir.write("status_socket = \"relative/socket\"\n[services]\n");
    let mut daemon = dir.daemon();
    daemon.log("status_socket must be an absolute socket path");
    assert!(!daemon.exit().success());
    let oversized_name = "a".repeat(1024 * 1024);
    let path = configuration(
        &dir,
        &format!(
            "[services.{oversized_name}]\nport = {}\ncommand = [\"unused\"]\n",
            port()
        ),
    );
    let mut daemon = dir.daemon();
    daemon.log("too many services or long names for status response");
    assert!(!daemon.exit().success());
    assert!(!path.exists());
    dir.write("[services]\n");
    let mut daemon = dir.ready_daemon();
    assert!(!path.exists());
    assert!(daemon.shutdown().success());
}

#[test]
fn large_response_to_nonreading_peer_times_out() {
    let dir = TestDir::new();
    let public = port();
    let long_name = "a".repeat(512 * 1024);
    let services = dir.service("echo", public, "", &[])
        + &format!(
            "[services.{long_name}]\nport = {}\ncommand = [\"unused\"]\n",
            port()
        );
    let path = configuration(&dir, &services);
    let mut daemon = dir.ready_daemon();
    let mut peer = ipc(&path);
    socket2::SockRef::from(&peer)
        .set_recv_buffer_size(4096)
        .unwrap();
    peer.write_all(b"STATUS 1\n").unwrap();
    round_trip(&mut connection(public), b"not blocked by status response");
    thread::sleep(Duration::from_millis(2500));
    // The server must have closed the peer even though the client never read.
    // Depending on kernel buffer sizes, the response may be partial or complete.
    assert!(
        matches!(peer.write_all(b"X"), Err(error) if matches!(error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset))
    );
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert!(!received.is_empty());
    assert!(received.len() <= 1024 * 1024);
    let response = request(&path, b"STATUS 1\n");
    assert!(response.contains(&long_name));
    assert!(response.ends_with("]}\n"));
    assert!(daemon.shutdown().success());
}

#[test]
fn reload_preserves_dependency_leases_and_status_reports_cooldown() {
    let dir = TestDir::new();
    let database = port();
    let app = port();
    let second = port();
    let failing = port();
    let dependent = port();
    let original = dir.service("database", database, "idle = 0", &[])
        + &dir.service("app", app, "idle = 0\ndepends_on = [\"database\"]", &[]);
    let path = configuration(
        &dir,
        &(original.clone()
            + &dir.service(
                "second",
                second,
                "idle = 0\ndepends_on = [\"database\"]",
                &[],
            )),
    );
    let mut daemon = dir.ready_daemon();
    let mut held = connection(app);
    let mut other = connection(second);
    round_trip(&mut held, b"app");
    round_trip(&mut other, b"second");
    wait(|| (field(&snapshot(&path, "database"), "dependency_references") == "2").then_some(()));
    assert_eq!(
        field(&snapshot(&path, "database"), "idle_remaining_ms"),
        "null"
    );
    let failing_config = format!(
        "[services.failing]\nport = {failing}\ncommand = [\"/missing\"]\nfailure_cooldown = 60\n"
    );
    configuration(
        &dir,
        &(original
            + &failing_config
            + &dir.service(
                "dependent",
                dependent,
                "depends_on = [\"failing\"]\nfailure_cooldown = 60",
                &[],
            )),
    );
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded");
    daemon.log("second: stopped generation 1");
    closed(&mut other);
    let all = request(&path, b"STATUS 1\n");
    assert!(!all.contains("\"name\":\"second\""));
    assert!(all.contains("\"name\":\"dependent\""));
    wait(|| (field(&snapshot(&path, "database"), "dependency_references") == "1").then_some(()));
    round_trip(&mut held, b"app after reload");
    assert_eq!(dir.count("database", "start "), 1);

    closed(&mut connection(dependent));
    let bad = wait(|| {
        let record = snapshot(&path, "failing");
        (field(&record, "state") == "\"cooldown\"").then_some(record)
    });
    let cooldown: u64 = field(&bad, "cooldown_remaining_ms").parse().unwrap();
    assert!(cooldown > 0 && cooldown <= 60000);
    assert_eq!(field(&bad, "last_failure"), "\"start_failed\"");
    let blocked = wait(|| {
        let record = snapshot(&path, "dependent");
        (field(&record, "state") == "\"cooldown\"").then_some(record)
    });
    assert_eq!(field(&blocked, "last_failure"), "\"dependency_failed\"");
    assert_eq!(dir.count("dependent", "start "), 0);
    // A read-only observation must not wake either service or extend cooldown.
    assert!(
        field(&snapshot(&path, "failing"), "cooldown_remaining_ms")
            .parse::<u64>()
            .unwrap()
            <= cooldown
    );
    round_trip(&mut held, b"still running");
    drop(held);
    daemon.log("database: stopped generation 1");
    assert!(daemon.shutdown().success());
}
