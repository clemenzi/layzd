use crate::config::Service;
use nix::libc;
use std::{
    collections::BTreeMap,
    fmt::{Display, Write},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, ErrorKind},
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::watch,
    task::JoinSet,
    time::{Instant, timeout},
};

const MAX_PEERS: usize = 16;
const MAX_RESPONSE: usize = 1024 * 1024;
const PEER_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST: &[u8] = b"STATUS 1\n";

#[derive(Clone, Copy, Default)]
pub enum State {
    #[default]
    Stopped,
    Starting,
    Running,
    Stopping,
    Failed,
    Cooldown,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Failed => "failed",
            Self::Cooldown => "cooldown",
        }
    }
}

#[derive(Default)]
pub struct Snapshot {
    pub state: State,
    pub backend_port: Option<u16>,
    pub managed_pid: Option<u32>,
    pub active_clients: usize,
    pub queued_clients: usize,
    pub busy_locks: usize,
    pub dependency_references: Option<watch::Sender<()>>,
    pub idle_at: Option<Instant>,
    pub cooldown_until: Option<Instant>,
}

struct ServiceStatus {
    name: String,
    snapshot: Snapshot,
    last_failure: Option<&'static str>,
}

#[derive(Clone)]
pub struct Status(Arc<Mutex<ServiceStatus>>);

impl Status {
    pub fn new(name: String) -> Self {
        Self(Arc::new(Mutex::new(ServiceStatus {
            name,
            snapshot: Snapshot::default(),
            last_failure: None,
        })))
    }

    pub fn publish(&self, snapshot: Snapshot) {
        self.0.lock().unwrap().snapshot = snapshot;
    }

    pub fn failure(&self, category: &'static str) {
        self.0.lock().unwrap().last_failure = Some(category);
    }

    fn append_json(&self, output: &mut String, now: Instant) {
        let status = self.0.lock().unwrap();
        let snapshot = &status.snapshot;
        let remaining = |deadline: Option<Instant>| {
            number(deadline.map(|deadline| deadline.saturating_duration_since(now).as_millis()))
        };
        let failure = status
            .last_failure
            .map_or_else(|| "null".into(), |category| format!("\"{category}\""));
        // Service names are validated ASCII identifiers, and states and failure
        // categories are fixed strings. All other fields are numbers or null.
        write!(
            output,
            concat!(
                "{{\"name\":\"{}\",\"state\":\"{}\",",
                "\"backend_port\":{},\"managed_pid\":{},",
                "\"active_clients\":{},\"queued_clients\":{},",
                "\"busy_locks\":{},\"dependency_references\":{},",
                "\"idle_remaining_ms\":{},\"cooldown_remaining_ms\":{},",
                "\"last_failure\":{}}}"
            ),
            status.name,
            snapshot.state.name(),
            number(snapshot.backend_port),
            number(snapshot.managed_pid),
            snapshot.active_clients,
            snapshot.queued_clients,
            snapshot.busy_locks,
            snapshot
                .dependency_references
                .as_ref()
                .map_or(0, watch::Sender::receiver_count),
            remaining(snapshot.idle_at),
            remaining(snapshot.cooldown_until),
            failure,
        )
        .unwrap();
    }
}

fn number(value: Option<impl Display>) -> String {
    value.map_or_else(|| "null".into(), |value| value.to_string())
}

pub type Registry = Arc<Mutex<BTreeMap<String, Status>>>;

pub struct Server {
    listener: UnixListener,
    socket: SocketPath,
    _lock: File,
    services: Registry,
    uid: u32,
}

struct SocketPath {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        // Only remove the socket this listener created.
        if fs::symlink_metadata(&self.path).is_ok_and(|metadata| {
            metadata.file_type().is_socket()
                && metadata.dev() == self.dev
                && metadata.ino() == self.ino
        }) && let Err(error) = fs::remove_file(&self.path)
        {
            eprintln!("status socket cleanup failed: {error}");
        }
    }
}

pub fn validate_size(services: &[Service]) -> io::Result<()> {
    // Limit the worst-case JSON response before accepting any requests.
    let size = services.iter().fold(64usize, |size, service| {
        size.saturating_add(service.name.len()).saturating_add(512)
    });
    if size > MAX_RESPONSE {
        return Err(io::Error::other(
            "too many services or long names for status response",
        ));
    }
    Ok(())
}

impl Server {
    pub async fn bind(path: &Path, services: &[Service]) -> io::Result<Self> {
        validate_size(services)?;
        // SAFETY: geteuid has no arguments or memory safety requirements.
        let uid = unsafe { libc::geteuid() };
        let path = private_path(path, uid)?;
        let directory = path.parent().unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(directory.join(".status.lock"))?;
        let metadata = lock.metadata()?;
        if !metadata.is_file() || metadata.uid() != uid || metadata.mode() & 0o777 != 0o600 {
            return Err(io::Error::other(
                "status lock must be a private regular file",
            ));
        }
        lock.try_lock().map_err(|error| {
            io::Error::other(format!("status directory already in use: {error}"))
        })?;

        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_socket() && metadata.uid() == uid => {
                // The lock excludes another lazyd instance using this directory.
                // Still refuse to remove any socket which might have a live peer.
                match timeout(PEER_TIMEOUT, UnixStream::connect(&path)).await {
                    Ok(Err(error)) if error.kind() == ErrorKind::ConnectionRefused => {
                        fs::remove_file(&path)?;
                    }
                    _ => return Err(io::Error::other("status socket is already in use")),
                }
            }
            Ok(_) => {
                return Err(io::Error::other(
                    "status socket path is not a user-owned socket",
                ));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let metadata = fs::symlink_metadata(&path)?;
        let socket = SocketPath {
            path,
            dev: metadata.dev(),
            ino: metadata.ino(),
        };
        fs::set_permissions(&socket.path, fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            listener,
            socket,
            _lock: lock,
            services: Arc::new(Mutex::new(
                services
                    .iter()
                    .map(|service| (service.name.clone(), Status::new(service.name.clone())))
                    .collect(),
            )),
            uid,
        })
    }

    pub fn entries(&self) -> Registry {
        self.services.clone()
    }

    pub async fn run(self, mut shutdown: watch::Receiver<()>) -> io::Result<()> {
        let mut peers = JoinSet::new();
        let mut retry_accept = Instant::now();
        eprintln!("lazyd: status socket at {}", self.socket.path.display());
        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                Some(_) = peers.join_next() => {},
                result = async {
                    if Instant::now() < retry_accept {
                        tokio::time::sleep_until(retry_accept).await;
                    }
                    self.listener.accept().await
                } => match result {
                    Ok((stream, _)) if peers.len() < MAX_PEERS && stream.peer_cred().is_ok_and(|cred| cred.uid() == self.uid) => {
                        peers.spawn(serve(stream, self.services.clone()));
                    }
                    Ok(_) => {},
                    Err(error) => {
                        eprintln!("status socket accept failed: {error}");
                        retry_accept = Instant::now() + Duration::from_secs(1);
                    }
                },
            }
        }
        peers.shutdown().await;
        Ok(())
    }
}

fn private_path(path: &Path, uid: u32) -> io::Result<PathBuf> {
    let directory = path.parent().unwrap();
    // Reject a directory symlink. Resolve the parent first to support /tmp on
    // macOS, where it is a symlink to a root-owned sticky directory.
    let parent = directory
        .parent()
        .ok_or_else(|| io::Error::other("status socket requires a private directory"))?
        .canonicalize()?;
    let directory = parent.join(
        directory
            .file_name()
            .ok_or_else(|| io::Error::other("status socket requires a private directory"))?,
    );
    for ancestor in parent.ancestors() {
        let metadata = fs::metadata(ancestor)?;
        if (metadata.uid() != 0 && metadata.uid() != uid)
            || (metadata.mode() & 0o022 != 0 && metadata.mode() & 0o1000 == 0)
        {
            return Err(io::Error::other(
                "status socket directory has an untrusted ancestor",
            ));
        }
    }
    match DirBuilder::new().mode(0o700).create(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    let metadata = fs::symlink_metadata(&directory)?;
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o777 != 0o700 {
        return Err(io::Error::other(
            "status socket directory must be user-owned with mode 0700",
        ));
    }
    Ok(directory.join(path.file_name().unwrap()))
}

async fn serve(mut stream: UnixStream, services: Registry) {
    let _ = timeout(PEER_TIMEOUT, async {
        for &expected in REQUEST {
            if stream.read_u8().await? != expected {
                return stream
                    .write_all(b"{\"version\":1,\"error\":\"invalid_request\"}\n")
                    .await;
            }
        }
        let now = Instant::now();
        let mut response = String::from("{\"version\":1,\"services\":[");
        for (index, service) in services.lock().unwrap().values().enumerate() {
            if index > 0 {
                response.push(',');
            }
            service.append_json(&mut response, now);
        }
        response.push_str("]}\n");
        if response.len() > MAX_RESPONSE {
            return stream
                .write_all(b"{\"version\":1,\"error\":\"response_too_large\"}\n")
                .await;
        }
        stream.write_all(response.as_bytes()).await
    })
    .await;
}
