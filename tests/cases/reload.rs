use crate::common::*;
use nix::sys::signal::Signal;
use std::{
    io::Read,
    net::{Shutdown, TcpListener, TcpStream},
    path::Path,
    thread,
    time::Duration,
};

#[test]
fn reload_adds_removes_and_updates_services_without_disturbing_unchanged_work() {
    let dir = TestDir::new();
    let unchanged = port();
    let removed = port();
    let stopped = port();
    let moved = port();
    let added = port();
    let original = dir.service("unchanged", unchanged, "idle = 0", &[]);
    dir.write(
        &(original.clone()
            + &dir.service("removed", removed, "", &[])
            + &format!("[services.stopped]\nport = {stopped}\ncommand = [\"/missing\"]\n")),
    );
    let mut daemon = dir.ready_daemon();
    let mut held = connection(unchanged);
    round_trip(&mut held, b"unchanged before reload");
    let path = dir.event("unchanged", "ipc ");
    let mut busy = ipc(&path);
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");
    let mut removed_client = connection(removed);
    round_trip(&mut removed_client, b"removed before reload");
    let removed_path = dir.event("removed", "ipc ");

    dir.write(
        &(original
            + &dir.service("stopped", moved, "", &[])
            + &dir.service("added", added, "", &[])),
    );
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded (3 TCP listeners)");
    daemon.log("removed: stopped generation 1");
    closed(&mut removed_client);
    assert!(!Path::new(&removed_path).exists());
    absent(removed);
    wait(|| TcpStream::connect((HOST, stopped)).is_err().then_some(()));
    round_trip(&mut connection(moved), b"new stopped config");
    round_trip(&mut connection(added), b"added service");
    round_trip(&mut held, b"unchanged after reload");
    held.shutdown(Shutdown::Write).unwrap();
    held.read_to_end(&mut Vec::new()).unwrap();
    // The existing lock keeps this idle=0 generation alive after its relay closes.
    thread::sleep(Duration::from_millis(100));
    round_trip(&mut connection(unchanged), b"lock survived reload");
    assert_eq!(dir.count("unchanged", "start "), 1);
    ipc_command(&mut busy, b"IDLE\n", b"OK\n");
    daemon.log("unchanged: stopped generation 1");
    assert!(daemon.shutdown().success());
}

#[test]
fn active_service_keeps_generation_settings_and_can_move_its_listener() {
    let dir = TestDir::new();
    let old_public = port();
    let new_public = port();
    let old_target = port();
    let new_target = port();
    dir.write(&dir.service(
        "echo",
        old_public,
        &format!("idle = 0\ntarget = {old_target}"),
        &[],
    ));
    let mut daemon = dir.ready_daemon();
    let mut old = connection(old_public);
    round_trip(&mut old, b"old target");
    let path = dir.event("echo", "ipc ");
    let mut busy = ipc(&path);
    ipc_command(&mut busy, b"BUSY\n", b"OK\n");
    dir.write(&dir.service(
        "echo",
        new_public,
        &format!("idle = 60\ntarget = {new_target}"),
        &[],
    ));
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded");
    wait(|| {
        TcpStream::connect((HOST, old_public))
            .is_err()
            .then_some(())
    });
    round_trip(&mut old, b"old relay remains live");
    round_trip(
        &mut connection(new_public),
        b"new listener, same generation",
    );
    assert_eq!(dir.count("echo", "start "), 1);
    absent(new_target);
    drop(old);
    ipc_command(&mut busy, b"IDLE\n", b"OK\n");
    daemon.log("echo: stopped generation 1");
    absent(old_target);
    round_trip(&mut connection(new_public), b"new generation settings");
    assert_eq!(dir.count("echo", "start "), 2);
    assert_eq!(
        dir.events("echo").last().unwrap(),
        &format!("ready {new_target}")
    );
    assert!(daemon.shutdown().success());
}

#[test]
fn rejected_reload_keeps_existing_listeners_and_configuration() {
    let dir = TestDir::new();
    let public = port();
    let staged = port();
    let conflict = TcpListener::bind((HOST, port())).unwrap();
    let occupied = conflict.local_addr().unwrap().port();
    let original = dir.service("original", public, "", &[]);
    dir.write(&original);
    let mut daemon = dir.ready_daemon();

    dir.write("invalid TOML");
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reload failed");
    round_trip(&mut connection(public), b"valid config remains");

    // The first listener stages successfully; the second conflicts. Neither
    // addition nor removal of the existing service may be committed.
    dir.write(&(dir.service("a", staged, "", &[]) + &dir.service("z", occupied, "", &[])));
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reload failed");
    absent(staged);
    round_trip(&mut connection(public), b"old listener remains");
    assert_eq!(dir.count("original", "start "), 1);

    dir.write(&(original + &dir.service("a", staged, "", &[])));
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded");
    round_trip(&mut connection(staged), b"subsequent reload succeeds");
    assert!(daemon.shutdown().success());
}

#[test]
fn reload_cannot_steal_an_active_generations_reserved_port() {
    let dir = TestDir::new();
    let public = port();
    let target = port();
    let original = dir.service(
        "echo",
        public,
        &format!("target = {target}"),
        &[("START_GATE", "1")],
    );
    dir.write(&original);
    let mut daemon = dir.ready_daemon();
    let mut held = connection(public);
    dir.event("echo", "start ");
    absent(target);
    // The original target is still reserved even before its process binds.
    dir.write(&(dir.service("echo", public, "", &[]) + &dir.service("other", target, "", &[])));
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reload failed");
    absent(target);
    dir.touch("echo", "start-release");
    round_trip(&mut held, b"original generation starts");
    assert!(daemon.shutdown().success());
}

#[test]
fn removing_failed_service_keeps_unrelated_services_running() {
    let dir = TestDir::new();
    let healthy = port();
    let failed = port();
    let good = dir.service("healthy", healthy, "idle = 60", &[]);
    let bad = dir.service(
        "failed",
        failed,
        &format!("idle = 0\nstop_timeout = 1\n{}", custom_stop()),
        &[("STOP_FAIL", "1")],
    );
    dir.write(&(good.clone() + &bad));
    let mut daemon = dir.ready_daemon();
    let mut held = connection(healthy);
    round_trip(&mut held, b"before failure");
    round_trip(&mut connection(failed), b"failed service");
    daemon.log("failed: cleanup failed");

    dir.write(&good);
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded");
    daemon.log("failed: retired after failure");
    absent(failed);
    round_trip(&mut held, b"healthy after removing failed service");

    dir.write(&(good + &bad));
    daemon.signal(Signal::SIGHUP);
    daemon.log("configuration reloaded");
    closed(&mut connection(failed));
    assert_eq!(dir.count("failed", "start "), 1);
    round_trip(&mut held, b"healthy after re-adding failed service");
    assert_eq!(dir.count("healthy", "start "), 1);
    assert!(!daemon.shutdown().success());
}
