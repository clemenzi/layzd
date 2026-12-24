use crate::common::*;
use nix::{errno::Errno, sys::signal::kill, unistd::Pid};
use std::{
    fs,
    io::{ErrorKind, Read, Write},
    thread,
    time::Duration,
};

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
    stream.write_all(b"queued").unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut echoed = [0; 6];
    let error = stream.read_exact(&mut echoed).unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut
    ));
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    dir.touch("echo", "healthy");
    stream.read_exact(&mut echoed).unwrap();
    assert_eq!(&echoed, b"queued");
    fs::remove_file(dir.service_dir("echo").join("healthy")).unwrap();
    daemon.log("health check failed (1/2)");
    dir.touch("echo", "healthy");
    wait(|| (dir.count("echo", "probe passed") >= 2).then_some(()));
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
    let checks = dir.count("echo", "health ");
    thread::sleep(Duration::from_millis(1200));
    assert_eq!(dir.count("echo", "health "), checks);
    assert_eq!(dir.count("echo", "launcher called"), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_stop_must_confirm_listener_closed() {
    for case in ["STOP_FAIL", "STOP_NOOP"] {
        let dir = TestDir::new();
        let public = port();
        dir.write(&detached(&dir, public, "idle = 0", &[(case, "1")]));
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
}

#[test]
fn startup_deadline_cancels_health_helper() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        &format!(
            "startup_timeout = 1\nhealthcheck_timeout = 30\n{}",
            healthcheck()
        ),
        &[],
    ));
    dir.touch("echo", "health-hang");
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    let pid = dir.event("echo", "health ").parse().unwrap();
    closed(&mut stream);
    daemon.log("startup failed");
    daemon.log("stopped generation 1");
    assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
    absent(dir.event("echo", "ready ").parse().unwrap());
    assert!(daemon.shutdown().success());
}

#[test]
fn shutdown_cancels_partially_started_launcher() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        "startup_timeout = 30",
        &[("LAUNCH_HANG", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    let pid = dir.event("echo", "launcher pid ").parse().unwrap();
    let target = dir.event("echo", "ready ").parse().unwrap();
    assert!(daemon.shutdown().success());
    closed(&mut stream);
    assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
    assert_eq!(dir.count("echo", "stop called"), 1);
    absent(target);
}

#[test]
fn detached_tcp_health_failure_stops_without_restart() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        "healthcheck_interval = 1\nhealthcheck_retries = 2",
        &[("STOP_NOOP", "1")],
    ));
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"ready");
    let info = dir.event("echo", "start ");
    let (pid, target) = info.split_once(' ').unwrap();
    kill(
        Pid::from_raw(pid.parse().unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    daemon.log("health check failed (1/2)");
    daemon.log("health check failed (2/2)");
    daemon.log("stopped generation 1");
    absent(target.parse().unwrap());
    assert_eq!(dir.count("echo", "launcher called"), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn detached_busy_lock_prevents_idle_until_released() {
    let dir = TestDir::new();
    let public = port();
    dir.write(&detached(
        &dir,
        public,
        &format!("idle = 1\nhealthcheck_interval = 1\n{}", healthcheck()),
        &[],
    ));
    dir.touch("echo", "healthy");
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"ready");
    let socket = dir.event("echo", "ipc ");
    let mut lock = ipc(&socket);
    ipc_command(&mut lock, b"BUSY\n", b"OK\n");
    drop(stream);
    wait(|| (dir.count("echo", "probe passed") >= 3).then_some(()));
    assert_eq!(dir.count("echo", "stop called"), 0);
    ipc_command(&mut lock, b"IDLE\n", b"OK\n");
    daemon.log("stopped generation 1");
    assert!(daemon.shutdown().success());
}

#[test]
fn foreground_shutdown_reaps_active_runtime_healthcheck() {
    let dir = TestDir::new();
    let public = port();
    let cwd = dir.service_dir("echo");
    let cwd = cwd.to_str().unwrap();
    dir.write(&dir.service(
        "echo",
        public,
        &format!(
            "cwd = {cwd:?}\nhealthcheck_interval = 1\nhealthcheck_timeout = 30\n{}",
            healthcheck()
        ),
        &[("HEALTH_CWD", cwd)],
    ));
    dir.touch("echo", "healthy");
    let mut daemon = dir.ready_daemon();
    let mut stream = connection(public);
    round_trip(&mut stream, b"ready");
    dir.touch("echo", "health-hang");
    wait(|| (dir.count("echo", "health ") >= 2).then_some(()));
    let event = dir
        .events("echo")
        .into_iter()
        .rfind(|line| line.starts_with("health "))
        .unwrap();
    let pid = event.strip_prefix("health ").unwrap().parse().unwrap();
    daemon.signal(nix::sys::signal::Signal::SIGINT);
    closed(&mut stream);
    assert!(daemon.exit().success());
    assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
    absent(dir.event("echo", "ready ").parse().unwrap());
}
