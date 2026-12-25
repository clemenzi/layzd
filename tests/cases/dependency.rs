use crate::common::*;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{
    fs,
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};

fn healthcheck() -> String {
    format!(
        "healthcheck = [\"env\", \"LAZYD_FIXTURE=health\", {}",
        &fixture_command()[1..]
    )
}

#[test]
fn dependency_graph_validation() {
    let dir = TestDir::new();
    let a = port();
    let b = port();
    for (first, second, message) in [
        ("[\"missing\"]", "[]", "invalid dependency"),
        ("[\"a\"]", "[]", "invalid dependency"),
        ("[\"b\", \"b\"]", "[]", "duplicate dependency"),
        ("[\"b\"]", "[\"a\"]", "dependency cycle"),
    ] {
        dir.write(
            &(dir.service("a", a, &format!("depends_on = {first}"), &[])
                + &dir.service("b", b, &format!("depends_on = {second}"), &[])),
        );
        let mut daemon = dir.daemon();
        daemon.log(message);
        assert!(!daemon.exit().success());
        absent(a);
        absent(b);
    }
}

#[test]
fn concurrent_transitive_and_shared_dependencies_wait_for_readiness_and_stay_alive() {
    let dir = TestDir::new();
    let leaf = port();
    let middle = port();
    let a = port();
    let b = port();
    dir.write(
        &(dir.service("leaf", leaf, &format!("idle = 0\n{}", healthcheck()), &[])
            + &dir.service("middle", middle, "idle = 0\ndepends_on = [\"leaf\"]", &[])
            + &dir.service("a", a, "idle = 0\ndepends_on = [\"middle\"]", &[])
            + &dir.service("b", b, "idle = 0\ndepends_on = [\"leaf\"]", &[])),
    );
    let mut daemon = dir.ready_daemon();
    let mut first = connection(a);
    let mut second = connection(a);
    let mut other = connection(b);
    dir.event("leaf", "health ");
    for name in ["middle", "a", "b"] {
        assert_eq!(dir.count(name, "start "), 0);
    }
    dir.touch("leaf", "healthy");
    round_trip(&mut first, b"a first");
    round_trip(&mut second, b"a second");
    round_trip(&mut other, b"b");
    for name in ["leaf", "middle", "a", "b"] {
        assert_eq!(dir.count(name, "start "), 1);
    }
    let target = dir.event("leaf", "ready ").parse().unwrap();
    drop((first, second));
    daemon.log("a: stopped generation 1");
    daemon.log("middle: stopped generation 1");
    // The second dependent still holds the leaf after the first tree stops.
    assert!(TcpStream::connect((HOST, target)).is_ok());
    round_trip(&mut other, b"b still running");
    drop(other);
    daemon.log("b: stopped generation 1");
    daemon.log("leaf: stopped generation 1");
    absent(target);
    assert!(daemon.shutdown().success());
}

#[test]
fn failed_dependency_releases_already_acquired_references() {
    let dir = TestDir::new();
    let good = port();
    let bad = port();
    let app = port();
    dir.write(
        &(dir.service("good", good, "idle = 0", &[])
            + &dir.service("bad", bad, "", &[("CRASH", "1")])
            + &dir.service("app", app, "depends_on = [\"good\", \"bad\"]", &[])),
    );
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(app));
    daemon.log("app: dependency startup failed");
    daemon.log("good: stopped generation 1");
    assert_eq!(dir.count("app", "start "), 0);
    absent(dir.event("good", "ready ").parse().unwrap());
    assert!(daemon.shutdown().success());
}

#[test]
fn failed_dependent_start_releases_dependency_reference() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, "idle = 0", &[])
            + &dir.service("app", app, "depends_on = [\"dep\"]", &[("CRASH", "1")])),
    );
    let mut daemon = dir.ready_daemon();
    closed(&mut connection(app));
    daemon.log("app: stopped generation 1");
    daemon.log("dep: stopped generation 1");
    absent(dir.event("dep", "ready ").parse().unwrap());
    assert!(daemon.shutdown().success());
}

#[test]
fn expired_dependency_demand_cancels_pending_startup() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, "startup_timeout = 30", &[("START_GATE", "1")])
            + &dir.service(
                "app",
                app,
                "startup_timeout = 1\ndepends_on = [\"dep\"]",
                &[],
            )),
    );
    let mut daemon = dir.ready_daemon();
    let mut pending = connection(app);
    dir.event("dep", "start ");
    closed(&mut pending);
    daemon.log("app: dependency startup failed: dependency readiness deadline expired");
    daemon.log("dep: stopped generation 1");
    assert_eq!(dir.count("app", "start "), 0);
    dir.touch("dep", "start-release");
    round_trip(&mut connection(app), b"new demand");
    assert_eq!(dir.count("dep", "start "), 2);
    assert!(daemon.shutdown().success());
}

#[test]
fn dependency_and_backend_share_startup_deadline() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, "idle = 0", &[("START_GATE", "1")])
            + &dir.service(
                "app",
                app,
                "startup_timeout = 2\ndepends_on = [\"dep\"]",
                &[("START_GATE", "1")],
            )),
    );
    let mut daemon = dir.ready_daemon();
    let mut pending = connection(app);
    let start = Instant::now();
    dir.event("dep", "start ");
    thread::sleep(Duration::from_millis(1100));
    dir.touch("dep", "start-release");
    dir.event("app", "start ");
    closed(&mut pending);
    assert!(start.elapsed() < Duration::from_secs(3));
    daemon.log("app: generation 1 startup failed: backend readiness deadline expired");
    daemon.log("app: stopped generation 1");
    daemon.log("dep: stopped generation 1");
    assert!(daemon.shutdown().success());
}

#[test]
fn dependency_exit_stops_transitive_dependents_until_new_demand() {
    let dir = TestDir::new();
    let dep = port();
    let middle = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, "", &[])
            + &dir.service("middle", middle, "depends_on = [\"dep\"]", &[])
            + &dir.service("app", app, "depends_on = [\"middle\"]", &[])),
    );
    let mut daemon = dir.ready_daemon();
    let mut client = connection(app);
    round_trip(&mut client, b"first");
    let pid = dir
        .event("dep", "start ")
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    kill(Pid::from_raw(pid), Signal::SIGKILL).unwrap();
    closed(&mut client);
    // Stop completion can occur in any order after unexpected failure.
    for name in ["dep", "middle", "app"] {
        let target = dir.event(name, "ready ").parse().unwrap();
        wait(|| TcpStream::connect((HOST, target)).is_err().then_some(()));
        assert_eq!(dir.count(name, "start "), 1);
    }
    round_trip(&mut connection(app), b"recovered");
    for name in ["dep", "middle", "app"] {
        assert_eq!(dir.count(name, "start "), 2);
    }
    assert!(daemon.shutdown().success());
}

#[test]
fn unhealthy_dependency_stops_dependent() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service(
            "dep",
            dep,
            &format!(
                "healthcheck_interval = 1\nhealthcheck_retries = 1\n{}",
                healthcheck()
            ),
            &[],
        ) + &dir.service("app", app, "depends_on = [\"dep\"]", &[])),
    );
    dir.touch("dep", "healthy");
    let mut daemon = dir.ready_daemon();
    let mut client = connection(app);
    round_trip(&mut client, b"ready");
    fs::remove_file(dir.service_dir("dep").join("healthy")).unwrap();
    closed(&mut client);
    daemon.log("app: stopped generation 1");
    assert_eq!(dir.count("app", "start "), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn shutdown_waits_for_dependent_cleanup_before_stopping_dependency() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, &custom_stop(), &[])
            + &dir.service(
                "app",
                app,
                &format!("depends_on = [\"dep\"]\n{}", custom_stop()),
                &[("STOP_GATE", "1")],
            )),
    );
    let mut daemon = dir.ready_daemon();
    let mut client = connection(app);
    round_trip(&mut client, b"ready");
    let target = dir.event("dep", "ready ").parse().unwrap();
    daemon.signal(Signal::SIGTERM);
    dir.event("app", "stop called");
    assert_eq!(dir.count("dep", "stop called"), 0);
    assert!(TcpStream::connect((HOST, target)).is_ok());
    dir.touch("app", "stop-release");
    daemon.log("app: stopped generation 1");
    daemon.log("dep: stopping generation 1");
    assert!(daemon.exit().success());
    closed(&mut client);
    absent(target);
}

#[test]
fn dependency_reuses_running_backend_and_combines_references_with_busy_locks() {
    let dir = TestDir::new();
    let dep = port();
    let app = port();
    dir.write(
        &(dir.service("dep", dep, "idle = 0", &[])
            + &dir.service("app", app, "idle = 0\ndepends_on = [\"dep\"]", &[])),
    );
    let mut daemon = dir.ready_daemon();
    let mut direct = connection(dep);
    round_trip(&mut direct, b"already running");
    let target = dir.event("dep", "ready ").parse().unwrap();
    let mut dependent = connection(app);
    round_trip(&mut dependent, b"uses existing generation");
    drop(direct);
    round_trip(&mut dependent, b"still alive");
    let mut busy = ipc(dir.event("dep", "ipc "));
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");
    drop(dependent);
    daemon.log("app: stopped generation 1");
    assert!(TcpStream::connect((HOST, target)).is_ok());
    ipc_command(&mut busy, b"IDLE\n", b"OK\n");
    daemon.log("dep: stopped generation 1");
    assert_eq!(dir.count("dep", "start "), 1);
    assert!(daemon.shutdown().success());
}

#[test]
fn shutdown_cancels_dependency_acquisition_and_releases_ready_references() {
    let dir = TestDir::new();
    let first = port();
    let second = port();
    let app = port();
    dir.write(
        &(dir.service("first", first, "idle = 0", &[])
            + &dir.service(
                "second",
                second,
                "startup_timeout = 30",
                &[("START_GATE", "1")],
            )
            + &dir.service("app", app, "depends_on = [\"first\", \"second\"]", &[])),
    );
    let mut daemon = dir.ready_daemon();
    let mut client = connection(app);
    dir.event("second", "start ");
    let target = dir.event("first", "ready ").parse().unwrap();
    assert!(daemon.shutdown().success());
    closed(&mut client);
    absent(target);
    assert_eq!(dir.count("app", "start "), 0);
}
