use crate::common::*;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{
    fs,
    net::{TcpListener, TcpStream},
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

#[test]
fn crash_recovers_foreground_generation_and_ipc() {
    let dir = TestDir::new();
    let public = port();
    let target = port();
    dir.write(&dir.service("echo", public, &format!("target = {target}"), &[]));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"started before kill");
    let path = dir.event("echo", "ipc ");
    let mut busy = ipc(&path);
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");

    let runtime = dir.runtime();
    assert_eq!(
        fs::metadata(&runtime).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let record = runtime.join("echo/generation");
    assert_eq!(
        fs::metadata(&record).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let contents = fs::read_to_string(record).unwrap();
    assert!(!contents.contains("FIXTURE_DIR"));
    assert!(!contents.contains("fixture_entry"));

    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());
    assert!(TcpStream::connect((HOST, target)).is_ok());

    let mut restarted = dir.daemon();
    restarted.log("echo: recovered previous generation");
    restarted.ready();
    assert!(!Path::new(&path).parent().unwrap().exists());
    absent(target);
    assert!(!runtime.join("echo").exists());
    assert_eq!(dir.count("echo", "start "), 1);

    round_trip(&mut connection(public), b"new generation");
    assert_eq!(dir.count("echo", "start "), 2);
    assert!(restarted.shutdown().success());
    assert!(!runtime.join("echo").exists());
}

#[test]
fn crash_during_stopping_recovers_ignoring_term_and_descendant() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        "idle = 0\nstop_timeout = 30",
        &[("IGNORE_TERM", "1"), ("DESCENDANT", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"before kill");
    let target = dir.event("echo", "ready ").parse().unwrap();
    let descendant = dir.event("echo", "descendant ");
    let desc_port = descendant
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    let path = dir.event("echo", "ipc ");
    drop(stream);
    daemon.log("echo: stopping generation");
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());

    let mut restarted = dir.daemon();
    restarted.log("echo: recovered previous generation");
    restarted.ready();
    absent(target);
    absent(desc_port);
    assert!(!Path::new(&path).exists());
    assert!(!dir.runtime().join("echo").exists());
    assert!(restarted.shutdown().success());
}

#[test]
fn mismatched_birth_identity_blocks_only_affected_service() {
    let dir = TestDir::new();
    let public = port();
    let unaffected = port();
    let target = port();
    dir.write(
        &(dir.service("echo", public, &format!("target = {target}"), &[])
            + &dir.service("other", unaffected, "", &[])),
    );
    let mut daemon = dir.ready_daemon();
    round_trip(&mut connection(public), b"before kill");
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());

    let record = dir.runtime().join("echo/backend");
    let original = fs::read_to_string(&record).unwrap();
    let mut changed: toml::Table = toml::from_str(&original).unwrap();
    changed.insert(
        "birth".into(),
        toml::Value::String("mismatched birth identity".into()),
    );
    fs::write(&record, toml::to_string(&changed).unwrap()).unwrap();

    let mut restarted = dir.daemon();
    restarted.log("process identity mismatch");
    restarted.ready();
    closed(&mut connection(public));
    round_trip(&mut connection(target), b"original still running");
    round_trip(&mut connection(unaffected), b"unaffected");
    assert_eq!(dir.count("echo", "start "), 1);
    assert!(!restarted.shutdown().success());

    fs::write(&record, original).unwrap();
    let mut restarted = dir.daemon();
    restarted.log("echo: recovered previous generation");
    restarted.ready();
    absent(target);
    assert!(restarted.shutdown().success());
}

#[test]
fn occupied_target_is_never_adopted_or_stopped() {
    let dir = TestDir::new();
    let public = port();
    let unrelated = TcpListener::bind((HOST, 0)).unwrap();
    let target = unrelated.local_addr().unwrap().port();
    dir.write(&dir.service("echo", public, &format!("target = {target}"), &[]));
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(public));
    daemon.log("backend port unavailable");
    assert!(dir.events("echo").is_empty());
    assert!(TcpStream::connect((HOST, target)).is_ok());
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_generation_with_unverifiable_ownership_stays_blocked() {
    let dir = TestDir::new();
    let public = port();
    let config = dir
        .service(
            "echo",
            public,
            &format!("foreground = false\n{}", custom_stop()),
            &[],
        )
        .replace("LAZYD_FIXTURE = \"server\"", "LAZYD_FIXTURE = \"launcher\"");
    dir.write(&config);
    let mut daemon = dir.ready_daemon();
    round_trip(&mut connection(public), b"before kill");
    let target = dir.event("echo", "ready ").parse().unwrap();
    let start = dir.event("echo", "start ");
    let pid = start.split_whitespace().next().unwrap().parse().unwrap();
    let path = dir.event("echo", "ipc ");
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());

    let mut restarted = dir.daemon();
    restarted.log("external cleanup ownership cannot be established");
    restarted.ready();
    closed(&mut connection(public));
    assert_eq!(dir.count("echo", "launcher called"), 1);
    assert_eq!(dir.count("echo", "stop called"), 0);
    round_trip(&mut connection(target), b"untouched detached backend");
    assert!(!restarted.shutdown().success());
    assert!(dir.runtime().join("echo/generation").exists());

    // The test owns this fixture. Clean up after verifying fail-closed behavior.
    kill(Pid::from_raw(pid), Signal::SIGTERM).unwrap();
    wait(|| TcpStream::connect((HOST, target)).is_err().then_some(()));
    fs::remove_dir_all(Path::new(&path).parent().unwrap()).unwrap();
}

#[test]
fn concurrent_daemons_cannot_share_runtime_directory() {
    let dir = TestDir::new();
    dir.write("[services]\n");
    let mut daemon = dir.ready_daemon();
    assert_eq!(fs::read_dir(dir.runtime()).unwrap().count(), 1);
    let mut concurrent = dir.daemon();
    concurrent.log("runtime directory is locked");
    assert!(!concurrent.exit().success());
    assert!(daemon.shutdown().success());
}

#[test]
fn replaced_ipc_path_is_not_removed() {
    let dir = TestDir::new();
    let public = port();
    let target = port();
    dir.write(&dir.service("echo", public, &format!("target = {target}"), &[]));
    let mut daemon = dir.ready_daemon();
    round_trip(&mut connection(public), b"before kill");
    let path = dir.event("echo", "ipc ");
    daemon.signal(Signal::SIGKILL);
    assert!(!daemon.exit().success());

    let unrelated = dir.service_dir("echo").join("unrelated");
    fs::write(&unrelated, "preserve this").unwrap();
    fs::remove_file(&path).unwrap();
    symlink(&unrelated, &path).unwrap();

    let mut restarted = dir.daemon();
    restarted.log("IPC path is not an owned socket");
    restarted.ready();
    closed(&mut connection(public));
    assert!(
        fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read_to_string(&unrelated).unwrap(), "preserve this");
    round_trip(&mut connection(target), b"original still running");
    assert!(!restarted.shutdown().success());

    fs::remove_file(&path).unwrap();
    let mut restarted = dir.daemon();
    restarted.log("echo: recovered previous generation");
    restarted.ready();
    assert!(!Path::new(&path).parent().unwrap().exists());
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "preserve this");
    assert!(restarted.shutdown().success());
}
