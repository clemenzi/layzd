use crate::common::*;
use nix::{
    errno::Errno,
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::path::Path;

#[test]
fn shutdown_closes_public_proxy_pending_and_busy_ipc() {
    let dir = TestDir::new();
    let active = port();
    let pending = port();
    dir.write(
        &(dir.service("active", active, "", &[])
            + &dir.service(
                "pending",
                pending,
                "startup_timeout = 30",
                &[("START_GATE", "1")],
            )),
    );
    let mut daemon = dir.ready_daemon();
    let mut a = connection(active);
    round_trip(&mut a, b"active");
    let a_path = dir.event("active", "ipc ");
    let mut busy = ipc(&a_path);
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");
    let mut p = connection(pending);
    let p_path = dir.event("pending", "ipc ");
    let p_info = dir.event("pending", "start ");
    let a_info = dir.event("active", "start ");
    daemon.signal(Signal::SIGTERM);
    closed(&mut p);
    closed(&mut a);
    assert!(daemon.exit().success());
    for path in [a_path, p_path] {
        assert!(!Path::new(&path).exists());
        assert!(!Path::new(&path).parent().unwrap().exists());
    }
    for info in [a_info, p_info] {
        let (pid, target) = info.split_once(' ').unwrap();
        assert_eq!(
            kill(Pid::from_raw(pid.parse().unwrap()), None),
            Err(Errno::ESRCH)
        );
        absent(target.parse().unwrap());
    }
    absent(active);
    absent(pending);
}

#[test]
fn sigkill_fallback_cleans_up_group_with_uncooperative_descendant() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        "stop_timeout = 1",
        &[("IGNORE_TERM", "1"), ("DESCENDANT", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"active");
    let desc = dir.event("echo", "descendant ");
    let (_, desc_port) = desc.split_once(' ').unwrap();
    let desc_port = desc_port.parse().unwrap();
    drop(connection(desc_port));
    daemon.signal(Signal::SIGINT);
    daemon.log("stop deadline expired, sending SIGKILL");
    assert!(daemon.exit().success());
    absent(public);
    absent(desc_port);
}

#[test]
fn failed_stop_keeps_service_failed_and_shutdown_returns_nonzero() {
    for case in ["STOP_FAIL", "STOP_NOOP", "STOP_GATE"] {
        let dir = TestDir::new();
        let public = port();
        let options = format!("idle = 0\nstop_timeout = 1\n{}", custom_stop());
        dir.write(&dir.service("echo", public, &options, &[(case, "1")]));
        let mut daemon = dir.ready_daemon();
        round_trip(&mut connection(public), b"first");
        daemon.log("cleanup failed");
        closed(&mut connection(public));
        assert_eq!(dir.count("echo", "start "), 1);
        assert_eq!(dir.count("echo", "stop called"), 1);
        assert!(!daemon.shutdown().success());
    }
}

#[test]
fn exited_leader_does_not_leave_its_group_running() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 0", &[("DESCENDANT", "1")]));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"active");
    let desc = dir.event("echo", "descendant ");
    let (_, desc_port) = desc.split_once(' ').unwrap();
    let desc_port = desc_port.parse().unwrap();
    drop(connection(desc_port));
    drop(stream);
    daemon.log("echo: stopped generation 1");
    wait(|| {
        std::net::TcpStream::connect((HOST, desc_port))
            .is_err()
            .then_some(())
    });
    assert!(daemon.shutdown().success());
}
