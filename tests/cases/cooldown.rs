use crate::common::*;
use nix::{sys::signal::Signal, unistd::Pid};
use std::{
    fs,
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

fn reject(port: u16) {
    let mut stream = connection(port);
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    closed(&mut stream);
}

fn kill_backend(dir: &TestDir) {
    let pid = fs::read_to_string(dir.service_dir("echo").join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    nix::sys::signal::kill(Pid::from_raw(pid), Signal::SIGKILL).unwrap();
}

#[test]
fn failed_generations_back_off_to_limit_and_reset_after_stable_readiness() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        "failure_cooldown = 1\nfailure_cooldown_max = 2\nfailure_cooldown_reset = 1",
        &[],
    ));
    dir.touch("echo", "crash");
    let mut daemon = dir.ready_daemon();

    for (generation, delay) in [(1, 1), (2, 2), (3, 2)] {
        closed(&mut connection(public));
        daemon.log(&format!("echo: startup cooldown for {delay}s"));
        let started = Instant::now();
        for _ in 0..5 {
            reject(public);
        }
        assert_eq!(dir.count("echo", "start "), generation);
        thread::sleep(Duration::from_millis(delay * 1000 + 100).saturating_sub(started.elapsed()));
        // Expiring the cooldown must not cause another attempt.
        assert_eq!(dir.count("echo", "start "), generation);
    }

    fs::remove_file(dir.service_dir("echo").join("crash")).unwrap();
    let mut client = connection(public);
    round_trip(&mut client, b"recovered");
    thread::sleep(Duration::from_millis(1100));
    round_trip(&mut client, b"stable");
    kill_backend(&dir);
    closed(&mut client);
    daemon.log("echo: startup cooldown for 1s");
    reject(public);
    thread::sleep(Duration::from_millis(1100));
    assert_eq!(dir.count("echo", "start "), 4);

    // Unexpected exit before the stability threshold increases the delay.
    let mut client = connection(public);
    round_trip(&mut client, b"short-lived");
    kill_backend(&dir);
    closed(&mut client);
    daemon.log("echo: startup cooldown for 2s");
    reject(public);
    assert!(daemon.shutdown().success());
}

#[test]
fn spawn_failure_cooldown_rejects_demand_even_after_port_is_available() {
    let dir = TestDir::new();
    let public = port();
    let held = TcpListener::bind((HOST, 0)).unwrap();
    let target = held.local_addr().unwrap().port();
    dir.write(&dir.service(
        "echo",
        public,
        &format!("target = {target}\nfailure_cooldown = 1"),
        &[],
    ));
    let mut daemon = dir.ready_daemon();

    closed(&mut connection(public));
    daemon.log("echo: could not start backend");
    daemon.log("echo: startup cooldown for 1s");
    drop(held);
    reject(public);
    assert!(dir.events("echo").is_empty());
    assert!(TcpStream::connect((HOST, target)).is_err());

    thread::sleep(Duration::from_millis(1100));
    assert!(dir.events("echo").is_empty());
    round_trip(&mut connection(public), b"new demand");
    assert!(daemon.shutdown().success());
}

#[test]
fn idle_shutdown_does_not_trigger_failure_cooldown() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service("echo", public, "idle = 0\nfailure_cooldown = 60", &[]));
    let mut daemon = dir.ready_daemon();
    for generation in 1..=3 {
        round_trip(&mut connection(public), b"normal cycle");
        daemon.log(&format!("echo: stopped generation {generation}"));
        assert_eq!(dir.count("echo", "start "), generation);
    }
    assert!(daemon.shutdown().success());
}

#[test]
fn failed_readiness_rejects_connections_during_cleanup_and_cooldown() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&dir.service(
        "echo",
        public,
        &format!(
            "startup_timeout = 1\nfailure_cooldown = 1\n{}",
            custom_stop()
        ),
        &[("START_GATE", "1"), ("STOP_GATE", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(public));
    daemon.log("backend readiness deadline expired");
    dir.event("echo", "stop called");
    reject(public);
    dir.touch("echo", "stop-release");
    daemon.log("echo: startup cooldown for 1s");
    reject(public);

    thread::sleep(Duration::from_millis(1100));
    assert_eq!(dir.count("echo", "start "), 1);
    dir.touch("echo", "start-release");
    round_trip(&mut connection(public), b"ready after cleanup");
    assert!(daemon.shutdown().success());
}
