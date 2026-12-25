use super::{HOST, wait};
use nix::{
    sys::signal::{SigHandler, Signal, kill, signal},
    unistd::Pid,
};
use std::{
    env, fs,
    io::{self, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    os::unix::process::CommandExt,
    path::PathBuf,
    process::{self, Command, Stdio},
    thread,
};

pub fn run(mode: &str) {
    let dir = PathBuf::from(env::var_os("FIXTURE_DIR").unwrap());
    let event = |line: String| {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(dir.join("events"))
            .unwrap();
        // Each event is appended in one write so concurrent fixture processes
        // cannot interleave the event text and newline.
        file.write_all(format!("{line}\n").as_bytes()).unwrap();
    };
    let gate = |name| wait(|| dir.join(name).exists().then_some(()));
    match mode {
        "launcher" => {
            event("launcher called".into());
            event(format!("launcher pid {}", process::id()));
            let _ = fs::remove_file(dir.join("pid"));
            let _child = Command::new(env::current_exe().unwrap())
                .args(["--exact", "fixture_entry", "--nocapture"])
                .env("LAZYD_FIXTURE", "server")
                .process_group(0)
                .stdin(Stdio::null())
                .spawn()
                .unwrap();
            wait(|| dir.join("pid").exists().then_some(()));
            if env::var_os("LAUNCH_HANG").is_some() {
                thread::sleep(std::time::Duration::from_secs(60));
            }
            if env::var_os("LAUNCH_FAIL").is_some() {
                process::exit(13);
            }
            // The launched server has its own process group and remains alive.
            process::exit(0);
        }
        "health" => {
            assert_eq!(env::var("HOST").unwrap(), HOST.to_string());
            assert!(env::var("PORT").unwrap().parse::<u16>().unwrap() > 0);
            assert!(PathBuf::from(env::var_os("LAZY_SOCKET").unwrap()).exists());
            if let Some(cwd) = env::var_os("HEALTH_CWD") {
                assert_eq!(
                    env::current_dir().unwrap().canonicalize().unwrap(),
                    PathBuf::from(cwd).canonicalize().unwrap()
                );
            }
            event(format!("health {}", process::id()));
            if dir.join("health-hang").exists() {
                thread::sleep(std::time::Duration::from_secs(60));
            }
            if dir.join("healthy").exists() {
                event("probe passed".into());
                process::exit(0);
            }
            process::exit(17);
        }
        "stop" => {
            event("stop called".into());
            if env::var_os("STOP_FAIL").is_some() {
                process::exit(12);
            }
            if env::var_os("STOP_GATE").is_some() {
                gate("stop-release");
            }
            if env::var_os("STOP_NOOP").is_none() {
                let pid: i32 = fs::read_to_string(dir.join("pid"))
                    .unwrap()
                    .parse()
                    .unwrap();
                // The fixture owns the recorded backend process.
                let _ = kill(Pid::from_raw(pid), Signal::SIGTERM);
            }
        }
        "descendant" => {
            // SAFETY: setting SIGTERM to SIG_IGN installs no custom handler.
            unsafe { signal(Signal::SIGTERM, SigHandler::SigIgn).unwrap() };
            let listener = TcpListener::bind((HOST, 0)).unwrap();
            event(format!(
                "descendant {} {}",
                process::id(),
                listener.local_addr().unwrap().port()
            ));
            for stream in listener.incoming() {
                drop(stream.unwrap());
            }
        }
        "server" => {
            let host: Ipv4Addr = env::var("HOST").unwrap().parse().unwrap();
            let port: u16 = env::var("LEGACY_PORT")
                .or_else(|_| env::var("PORT"))
                .unwrap()
                .parse()
                .unwrap();
            let socket = env::var("LAZY_SOCKET").unwrap();
            if env::var_os("IGNORE_TERM").is_some() {
                // SAFETY: setting SIGTERM to SIG_IGN installs no custom handler.
                unsafe { signal(Signal::SIGTERM, SigHandler::SigIgn).unwrap() };
            }
            let mut descendant = if env::var_os("DESCENDANT").is_some() {
                Some(
                    Command::new(env::current_exe().unwrap())
                        .args(["--exact", "fixture_entry", "--nocapture"])
                        .env("LAZYD_FIXTURE", "descendant")
                        .stdin(Stdio::null())
                        .spawn()
                        .unwrap(),
                )
            } else {
                None
            };
            fs::write(dir.join("pid"), process::id().to_string()).unwrap();
            event(format!("ipc {socket}"));
            event(format!("start {} {port}", process::id()));
            if env::var_os("CRASH").is_some() || dir.join("crash").exists() {
                process::exit(23);
            }
            if env::var_os("START_GATE").is_some() {
                gate("start-release");
            }
            let listener = TcpListener::bind((host, port)).unwrap();
            event(format!("ready {port}"));
            for stream in listener.incoming() {
                thread::spawn(move || echo(stream.unwrap()));
                if let Some(child) = &mut descendant {
                    let _ = child.try_wait();
                }
            }
        }
        _ => panic!("unknown fixture mode"),
    }
}

fn echo(mut stream: TcpStream) {
    let mut buf = [0; 8192];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                let _ = stream.write_all(b"EOF");
                return;
            }
            Ok(count) => {
                if stream.write_all(&buf[..count]).is_err() {
                    return;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}
