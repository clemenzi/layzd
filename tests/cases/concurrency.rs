use crate::common::*;
use std::{
    io::{Read, Write},
    sync::Barrier,
    thread,
};

#[test]
fn simultaneous_clients_share_one_cold_start() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        "max_connections = 24",
        &[("START_GATE", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let connected = Barrier::new(25);
    thread::scope(|scope| {
        for i in 0..24 {
            let connected = &connected;
            scope.spawn(move || {
                let mut stream = connection(public);
                let payload = vec![i; 2048];
                stream.write_all(&payload).unwrap();
                connected.wait();
                let mut echoed = vec![0; payload.len()];
                stream.read_exact(&mut echoed).unwrap();
                assert_eq!(echoed, payload);
            });
        }
        connected.wait();
        dir.event("echo", "start ");
        assert_eq!(dir.count("echo", "start "), 1);
        dir.touch("echo", "start-release");
    });
    assert_eq!(dir.count("echo", "start "), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn pending_limit_and_readiness_timeout_release_admissions() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        "max_connections = 1\nstartup_timeout = 1",
        &[("START_GATE", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let mut waiting = connection(public);
    waiting.write_all(b"pending").unwrap();
    let path = dir.event("echo", "ipc ");
    let first = dir.event("echo", "start ");
    closed(&mut connection(public));
    drop(waiting);
    daemon.log("backend readiness deadline expired");
    daemon.log("echo: stopped generation 1");
    assert!(!std::path::Path::new(&path).exists());
    let pid = first.split_whitespace().next().unwrap().parse().unwrap();
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
        Err(nix::errno::Errno::ESRCH)
    );
    dir.touch("echo", "start-release");
    round_trip(&mut connection(public), b"capacity recovered");
    assert!(daemon.shutdown().success());
}

#[test]
fn demand_during_custom_stop_queues_and_restarts_once() {
    let dir = TestDir::new();
    let public = port();
    let options = format!("idle = 0\nstop_timeout = 4\n{}", custom_stop());
    dir.write(&dir.service("echo", public, &options, &[("STOP_GATE", "1")]));
    let mut daemon = dir.ready_daemon();
    let mut first = connection(public);
    round_trip(&mut first, b"first");
    let path = dir.event("echo", "ipc ");
    drop(first);
    dir.event("echo", "stop called");
    ipc_command(&mut ipc(path), b"BUSY\n", b"ERR\n");

    let mut a = connection(public);
    let mut b = connection(public);
    assert_eq!(dir.count("echo", "start "), 1);
    dir.touch("echo", "stop-release");
    round_trip(&mut a, b"queued a");
    round_trip(&mut b, b"queued b");
    assert_eq!(dir.count("echo", "start "), 2);
    assert_eq!(dir.count("echo", "stop called"), 1);
    assert!(daemon.shutdown().success());
    assert_eq!(dir.count("echo", "stop called"), 2);
}

#[test]
fn stopping_admissions_expire_without_starting_new_generation() {
    let dir = TestDir::new();
    let public = port();
    let options = format!(
        "idle = 0\nstop_timeout = 5\nstartup_timeout = 1\n{}",
        custom_stop()
    );
    dir.write(&dir.service("echo", public, &options, &[("STOP_GATE", "1")]));
    let mut daemon = dir.ready_daemon();
    round_trip(&mut connection(public), b"first");
    dir.event("echo", "stop called");
    closed(&mut connection(public));
    dir.touch("echo", "stop-release");
    daemon.log("echo: stopped generation 1");
    assert_eq!(dir.count("echo", "start "), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn ipc_can_hold_a_generation_from_startup_through_idle() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 0", &[("START_GATE", "1")]));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    let path = dir.event("echo", "ipc ");
    let mut lock = ipc(path);
    ipc_command(&mut lock, b"BUSY\n", b"OK\n");
    dir.touch("echo", "start-release");
    round_trip(&mut stream, b"ready");
    drop(stream);
    ipc_command(&mut lock, b"BUSY\n", b"OK\n");
    ipc_command(&mut lock, b"IDLE\n", b"OK\n");
    daemon.log("echo: stopped generation 1");
    assert_eq!(dir.count("echo", "start "), 1);
    assert!(daemon.shutdown().success());
}
