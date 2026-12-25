use crate::common::*;
use std::net::{Ipv6Addr, SocketAddr, TcpListener};

#[test]
fn rejects_missing_and_invalid_configuration() {
    let dir = TestDir::new();
    let mut daemon = dir.daemon();
    daemon.log("services.toml");
    assert!(!daemon.exit().success());

    for (document, message) in [
        (
            "[services.bad]\nport = 0\ncommand = [\"echo\"]",
            "port and target",
        ),
        (
            "[services.bad]\nport = 65536\ncommand = [\"echo\"]",
            "invalid TOML",
        ),
        (
            "[services.bad]\nport = 80\ncommand = []",
            "nonempty executable",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"\"]",
            "nonempty executable",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nstop = []",
            "stop needs",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nstartup_timeout = 0",
            "startup_timeout must",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nstop_timeout = 0",
            "stop_timeout must",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nfailure_cooldown = 61",
            "failure_cooldown must not exceed",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nfailure_cooldown_max = 0",
            "failure_cooldown_max must",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nfailure_cooldown_reset = 0",
            "failure_cooldown_reset must",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nmax_connections = 0",
            "max_connections",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nidle = -1",
            "invalid TOML",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nidle = 999999999",
            "idle must",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nhost = \"localhost\"",
            "unknown field",
        ),
        (
            "[services.\"bad name\"]\nport = 80\ncommand = [\"echo\"]",
            "service names",
        ),
        (
            "[services.bad]\nport = 80\ncommand = [\"echo\"]\nenv = { PORT = \"90\" }",
            "PORT is reserved",
        ),
        (
            "[services.a]\nport = 80\ncommand = [\"echo\"]\n[services.b]\nport = 80\ncommand = [\"echo\"]",
            "duplicate listener",
        ),
        (
            "[services.a]\nport = 80\ncommand = [\"echo\"]\ntarget = 82\n[services.b]\nport = 81\ncommand = [\"echo\"]\ntarget = 82",
            "duplicate target",
        ),
        (
            "[services.a]\nport = 80\nbind = \"0.0.0.0\"\ncommand = [\"echo\"]\n[services.b]\nport = 81\ncommand = [\"echo\"]\ntarget = 80",
            "conflicts with a public listener",
        ),
    ] {
        dir.write(document);
        let mut daemon = dir.daemon();
        daemon.log(message);
        assert!(!daemon.exit().success(), "{document}");
    }
}

#[test]
fn public_bind_is_all_or_nothing() {
    let held = TcpListener::bind((HOST, 0)).unwrap();
    let free = port();
    let dir = TestDir::new();
    dir.write(
        &(dir.service("a", free, "", &[])
            + &dir.service("z", held.local_addr().unwrap().port(), "", &[])),
    );
    let mut daemon = dir.daemon();
    daemon.log("z: cannot bind");
    assert!(!daemon.exit().success());
    absent(free);
    assert!(dir.events("a").is_empty());
    assert!(dir.events("z").is_empty());
}

#[test]
fn defaults_override_and_ipv6() {
    let dir = TestDir::new();
    let v4 = port();
    let v6 = port();
    let settings = "[defaults]\nbind = \"::1\"\nidle = 60\nmax_connections = 1\n";
    dir.write(
        &(settings.to_owned()
            + &dir.service(
                "v4",
                v4,
                "bind = \"127.0.0.1\"\nidle = 0\nmax_connections = 2",
                &[],
            )
            + &dir.service("v6", v6, "", &[])),
    );
    let mut daemon = dir.ready_daemon();
    let mut a = connection(v4);
    let mut b = connection(v4);
    round_trip(&mut a, b"hot");
    round_trip(&mut b, b"override");
    drop((a, b));
    daemon.log("v4: stopped generation 1");
    let mut c = client(SocketAddr::from((Ipv6Addr::LOCALHOST, v6)));
    round_trip(&mut c, b"public IPv6 -> IPv4 backend");
    closed(&mut client(SocketAddr::from((Ipv6Addr::LOCALHOST, v6))));
    assert!(daemon.shutdown().success());
}

#[test]
fn relative_xdg_path_falls_back_to_home() {
    let dir = TestDir::new();
    let home = tempfile::tempdir_in("/tmp").unwrap();
    let path = home.path().join(".config/lazy");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("services.toml"), "[services]\n").unwrap();
    let mut daemon = dir.run(|cmd| {
        cmd.env("HOME", home.path())
            .env("XDG_CONFIG_HOME", "relative");
    });
    daemon.log("ready (0 TCP listeners)");
    assert!(daemon.shutdown().success());
}
