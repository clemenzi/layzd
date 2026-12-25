pub mod fixture;

use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        atomic::{AtomicU16, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

pub const DEADLINE: Duration = Duration::from_secs(8);
pub const HOST: Ipv4Addr = Ipv4Addr::LOCALHOST;

pub fn port() -> u16 {
    // Stay below the usual automatic client-port ranges on macOS and Linux
    // so parallel tests cannot claim one another's listener ports as sources.
    static NEXT: AtomicU16 = AtomicU16::new(20000);
    loop {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        assert!(port < 30000, "no free test port");
        if let Ok(_v4) = TcpListener::bind((HOST, port))
            && let Ok(_v6) = TcpListener::bind((Ipv6Addr::LOCALHOST, port))
        {
            return port;
        }
    }
}

pub fn wait<T>(mut condition: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = condition() {
            return value;
        }
        assert!(Instant::now() < end, "condition timed out");
        thread::sleep(Duration::from_millis(10));
    }
}

pub struct TestDir {
    root: TempDir,
    config: PathBuf,
}

impl TestDir {
    pub fn new() -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let config = root.path().join("lazy/services.toml");
        fs::create_dir(config.parent().unwrap()).unwrap();
        Self { root, config }
    }

    pub fn write(&self, config: &str) {
        fs::write(&self.config, config).unwrap();
    }

    pub fn daemon(&self) -> Daemon {
        self.run(|_| {})
    }

    pub fn ready_daemon(&self) -> Daemon {
        let mut daemon = self.daemon();
        daemon.ready();
        daemon
    }

    pub fn run(&self, configure: impl FnOnce(&mut Command)) -> Daemon {
        let mut command = Command::new(env!("CARGO_BIN_EXE_lazyd"));
        command
            .env("XDG_CONFIG_HOME", self.root.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        configure(&mut command);
        Daemon::spawn(command)
    }

    pub fn service(
        &self,
        name: &str,
        port: u16,
        options: &str,
        fixture_options: &[(&str, &str)],
    ) -> String {
        let dir = self.service_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let command = fixture_command();
        let mut env = format!(
            "LAZYD_FIXTURE = \"server\", FIXTURE_DIR = {:?}",
            dir.to_str().unwrap()
        );
        for (key, value) in fixture_options {
            env.push_str(&format!(", {key} = {value:?}"));
        }
        format!(
            "\n[services.{name}]\nport = {port}\ncommand = {command}\nenv = {{ {env} }}\n{options}\n"
        )
    }

    pub fn runtime(&self) -> PathBuf {
        self.config.parent().unwrap().join("runtime")
    }

    pub fn service_dir(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    pub fn events(&self, name: &str) -> Vec<String> {
        fs::read_to_string(self.service_dir(name).join("events"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    pub fn event(&self, name: &str, prefix: &str) -> String {
        wait(|| {
            self.events(name)
                .into_iter()
                .find_map(|line| line.strip_prefix(prefix).map(str::to_owned))
        })
    }

    pub fn count(&self, name: &str, prefix: &str) -> usize {
        self.events(name)
            .iter()
            .filter(|line| line.starts_with(prefix))
            .count()
    }

    pub fn touch(&self, name: &str, file: &str) {
        fs::write(self.service_dir(name).join(file), "").unwrap();
    }
}

pub fn fixture_command() -> String {
    format!(
        "[{:?}, \"--exact\", \"fixture_entry\", \"--nocapture\"]",
        std::env::current_exe().unwrap().to_str().unwrap()
    )
}

pub struct Daemon {
    child: Child,
    messages: mpsc::Receiver<String>,
    seen: Vec<String>,
}

impl Daemon {
    fn spawn(mut command: Command) -> Self {
        let mut child = command.spawn().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (sender, messages) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            messages,
            seen: Vec::new(),
        }
    }

    pub fn log(&mut self, text: &str) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let line = self
                .messages
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!("waiting for {text:?}: {error}; logs: {:?}", self.seen)
                });
            let hit = line.contains(text);
            self.seen.push(line);
            if hit {
                return;
            }
        }
    }

    pub fn ready(&mut self) {
        self.log("lazyd: ready");
    }

    pub fn signal(&self, signal: Signal) {
        kill(Pid::from_raw(self.child.id() as i32), signal).unwrap();
    }

    pub fn exit(&mut self) -> ExitStatus {
        wait(|| self.child.try_wait().unwrap())
    }

    pub fn shutdown(&mut self) -> ExitStatus {
        self.signal(Signal::SIGTERM);
        self.exit()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_some() {
            return;
        }
        let _ = kill(Pid::from_raw(self.child.id() as i32), Signal::SIGTERM);
        let deadline = Instant::now() + DEADLINE;
        while matches!(self.child.try_wait(), Ok(None)) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub fn connection(port: u16) -> TcpStream {
    client((HOST, port).into())
}

pub fn client(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, DEADLINE).unwrap();
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    stream.set_write_timeout(Some(DEADLINE)).unwrap();
    stream
}

pub fn round_trip(stream: &mut TcpStream, data: &[u8]) {
    stream.write_all(data).unwrap();
    let mut result = vec![0; data.len()];
    stream.read_exact(&mut result).unwrap();
    assert_eq!(result, data);
}

pub fn closed(stream: &mut TcpStream) {
    match stream.read(&mut [0]) {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ) => {}
        other => panic!("expected closed connection, got {other:?}"),
    }
}

pub fn ipc(path: impl AsRef<Path>) -> UnixStream {
    let stream = UnixStream::connect(path).unwrap();
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    stream.set_write_timeout(Some(DEADLINE)).unwrap();
    stream
}

pub fn ipc_command(stream: &mut UnixStream, command: &[u8], reply: &[u8]) {
    stream.write_all(command).unwrap();
    let mut result = vec![0; reply.len()];
    stream.read_exact(&mut result).unwrap();
    assert_eq!(result, reply);
}

pub fn absent(port: u16) {
    assert_eq!(
        TcpStream::connect((HOST, port)).unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );
}

pub fn custom_stop() -> String {
    format!(
        "stop = {}",
        fixture_command().replace("fixture_entry", "fixture_stop")
    )
}
