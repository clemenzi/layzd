use crate::common::*;
use nix::{errno::Errno, sys::signal::kill, unistd::Pid};
use std::{fs, thread, time::Duration};

fn detached(dir: &TestDir, public: u16, options: &str, env: &[(&str, &str)]) -> String {
    dir.service(
        "echo",
        public,
        &format!("foreground = false\n{}\n{options}", custom_stop()),
        env,
    )
    .replace("LAYZD_FIXTURE = \"server\"", "LAYZD_FIXTURE = \"launcher\"")
}

fn healthcheck() -> String {
    // Override the inherited fixture mode for this helper.
    format!(
        "healthcheck = [\"env\", \"LAYZD_FIXTURE=health\", {}",
        &fixture_command()[1..]
    )
}

#[test]
fn detached_readiness_and_idle_cleanup() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        "idle = 2\nhealthcheck_interval = 1",
        &[],
    ));
    let mut daemon = dir.ready_daemon();
    let mut a = connection(public);
    let mut b = connection(public);
    round_trip(&mut a, b"one");
    round_trip(&mut b, b"two");
    thread::sleep(Duration::from_secs(3));
    round_trip(&mut a, b"still running");
    assert_eq!(dir.count("echo", "launcher called"), 1);
    let target = dir.event("echo", "ready ").parse().unwrap();
    drop((a, b));
    daemon.log("stopped generation 1");
    absent(target);
    assert_eq!(dir.count("echo", "stop called"), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_failed_launcher_is_cleaned_up() {
    for case in ["LAUNCH_FAIL", "LAUNCH_HANG"] {
        let dir = TestDir::new();
        let public = port();
        dir.write(&detached(
            &dir,
            public,
            "startup_timeout = 1",
            &[(case, "1")],
        ));
        let mut daemon = dir.ready_daemon();
        closed(&mut connection(public));
        daemon.log("startup failed");
        daemon.log("stopped generation 1");
        assert_eq!(dir.count("echo", "stop called"), 1);
        assert!(daemon.shutdown().success());
    }
}

#[test]
fn custom_readiness_and_consecutive_runtime_failures() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        &format!(
            "healthcheck_interval = 1\nhealthcheck_retries = 2\n{}",
            healthcheck()
        ),
        &[],
    ));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    dir.event("echo", "health ");
    assert_eq!(dir.count("echo", "stop called"), 0);
    dir.touch("echo", "healthy");
    round_trip(&mut stream, b"ready");
    fs::remove_file(dir.service_dir("echo").join("healthy")).unwrap();
    daemon.log("health check failed (1/2)");
    dir.touch("echo", "healthy");
    let count = dir.count("echo", "health ");
    wait(|| (dir.count("echo", "health ") > count).then_some(()));
    thread::sleep(Duration::from_millis(100));
    fs::remove_file(dir.service_dir("echo").join("healthy")).unwrap();
    daemon.log("health check failed (1/2)");
    daemon.log("health check failed (2/2)");
    closed(&mut stream);
    daemon.log("stopped generation 1");
    assert_eq!(dir.count("echo", "launcher called"), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn shutdown_cancels_hanging_health_check() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        &format!("healthcheck_timeout = 30\n{}", healthcheck()),
        &[],
    ));
    dir.touch("echo", "health-hang");
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    let pid = dir.event("echo", "health ").parse().unwrap();
    assert!(daemon.shutdown().success());
    closed(&mut stream);
    assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
    absent(dir.event("echo", "ready ").parse().unwrap());
}

#[test]
fn runtime_health_timeout_is_reaped_without_preventing_idle() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        &format!(
            "idle = 1\nhealthcheck_interval = 1\nhealthcheck_timeout = 1\n{}",
            healthcheck()
        ),
        &[],
    ));
    dir.touch("echo", "healthy");
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"ready");
    dir.touch("echo", "health-hang");
    daemon.log("health check failed (1/3)");
    let event = dir
        .events("echo")
        .into_iter()
        .rfind(|line| line.starts_with("health "))
        .unwrap();
    let pid = event.strip_prefix("health ").unwrap().parse().unwrap();
    assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
    round_trip(&mut stream, b"still running");
    drop(stream);
    daemon.log("stopped generation 1");
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_stop_must_confirm_listener_closed() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(&dir, public, "idle = 0", &[("STOP_NOOP", "1")]));
    let mut daemon = dir.ready_daemon();
    round_trip(&mut connection(public), b"ready");
    daemon.log("cleanup failed");
    closed(&mut connection(public));
    assert_eq!(dir.count("echo", "launcher called"), 1);
    // Explicitly clean up the fixture left running by the intentionally bad stop.
    let info = dir.event("echo", "start ");
    let (pid, target) = info.split_once(' ').unwrap();
    kill(
        Pid::from_raw(pid.parse().unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    wait(|| {
        std::net::TcpStream::connect((HOST, target.parse().unwrap()))
            .is_err()
            .then_some(())
    });
    assert!(!daemon.shutdown().success());
}
