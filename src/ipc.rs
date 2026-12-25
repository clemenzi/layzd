use crate::{
    config::Service,
    runtime::{GenerationRecord, Runtime},
};
use std::{
    collections::HashSet,
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, oneshot},
    task::{self, Id, JoinSet},
    time::timeout,
};

const MAX_PEERS: usize = 32;
const MAX_LINE: usize = 16;
const FIRST_LINE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct Ipc {
    listener: UnixListener,
    peers: JoinSet<()>,
    busy: HashSet<Id>,
    tx: mpsc::Sender<Request>,
    rx: mpsc::Receiver<Request>,
    request: Option<Request>,
    retry_accept: tokio::time::Instant,
    socket: SocketPath,
}

struct SocketPath {
    dir: PathBuf,
    path: PathBuf,
    bound: bool,
}

impl SocketPath {
    fn cleanup(&mut self) -> io::Result<()> {
        if self.bound {
            match fs::remove_file(&self.path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            self.bound = false;
        }
        match fs::remove_dir(&self.dir) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}

struct Request {
    peer: Id,
    busy: bool,
    reply: oneshot::Sender<bool>,
}

impl Ipc {
    pub fn new(
        service: &Service,
        target: u16,
        runtime: &Runtime,
    ) -> io::Result<(Self, GenerationRecord)> {
        // A short trusted parent keeps the name below macOS's sun_path limit.
        let dir = tempfile::Builder::new()
            .prefix("lzd-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in("/tmp")?
            .keep();
        let mut socket = SocketPath {
            path: dir.join("ipc"),
            dir,
            bound: false,
        };
        let record = runtime.begin(service, target, &socket.path)?;
        let listener = (|| {
            let listener = UnixListener::bind(&socket.path)?;
            socket.bound = true;
            fs::set_permissions(&socket.path, fs::Permissions::from_mode(0o600))?;
            Ok::<_, io::Error>(listener)
        })();
        let listener = match listener {
            Ok(listener) => listener,
            Err(error) => {
                if socket.cleanup().is_ok() {
                    let _ = record.remove();
                }
                return Err(error);
            }
        };
        let (tx, rx) = mpsc::channel(MAX_PEERS);
        Ok((
            Self {
                listener,
                peers: JoinSet::new(),
                busy: HashSet::new(),
                tx,
                rx,
                request: None,
                retry_accept: tokio::time::Instant::now(),
                socket,
            },
            record,
        ))
    }

    pub fn path(&self) -> &Path {
        &self.socket.path
    }

    pub fn busy_count(&self) -> usize {
        self.busy.len()
    }

    pub fn is_busy(&self) -> bool {
        !self.busy.is_empty()
    }

    pub async fn next(&mut self) {
        tokio::select! {
            result = async {
                if tokio::time::Instant::now() < self.retry_accept {
                    tokio::time::sleep_until(self.retry_accept).await;
                }
                self.listener.accept().await
            } => match result {
                Ok((stream, _)) if self.peers.len() < MAX_PEERS => {
                    self.peers.spawn(serve(stream, self.tx.clone()));
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!("IPC accept failed: {error}");
                    self.retry_accept = tokio::time::Instant::now() + Duration::from_secs(1);
                }
            },
            Some(request) = self.rx.recv() => self.request = Some(request),
            Some(result) = self.peers.join_next_with_id() => {
                let id = match result {
                    Ok((id, ())) => id,
                    Err(error) => error.id(),
                };
                self.busy.remove(&id);
            }
        }
    }

    pub fn apply(&mut self, stopping: bool) -> Option<(oneshot::Sender<bool>, bool)> {
        let request = self.request.take()?;
        if !stopping && !request.reply.is_closed() {
            if request.busy {
                self.busy.insert(request.peer);
            } else {
                self.busy.remove(&request.peer);
            }
        }
        Some((request.reply, !stopping))
    }

    pub async fn close(mut self) -> io::Result<()> {
        self.peers.shutdown().await;
        self.discard()
    }

    pub fn discard(mut self) -> io::Result<()> {
        drop(self.listener);
        self.socket.cleanup()
    }
}

async fn serve(stream: UnixStream, tx: mpsc::Sender<Request>) {
    let mut stream = BufReader::with_capacity(MAX_LINE, stream);
    let Ok(result) = timeout(FIRST_LINE_TIMEOUT, read_command(&mut stream)).await else {
        return;
    };
    let mut command = result;
    loop {
        let response = match command {
            Ok(Some(Command::Busy | Command::Idle)) => {
                let (reply, result) = oneshot::channel();
                let busy = matches!(command, Ok(Some(Command::Busy)));
                if tx
                    .send(Request {
                        peer: task::id(),
                        busy,
                        reply,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                if result.await.unwrap_or(false) {
                    b"OK\n".as_slice()
                } else {
                    b"ERR\n"
                }
            }
            Ok(Some(Command::Invalid)) => b"ERR\n",
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                let _ = stream.write_all(b"ERR\n").await;
                return;
            }
            Ok(None) | Err(_) => return,
        };
        if stream.write_all(response).await.is_err() {
            return;
        }
        command = read_command(&mut stream).await;
    }
}

enum Command {
    Busy,
    Idle,
    Invalid,
}

async fn read_command(stream: &mut BufReader<UnixStream>) -> io::Result<Option<Command>> {
    let mut line = [0; MAX_LINE];
    let mut used = 0;
    loop {
        let available = stream.fill_buf().await?;
        if available.is_empty() {
            return Ok((used != 0).then_some(Command::Invalid));
        }
        let end = available.iter().position(|&b| b == b'\n');
        let take = end.map_or(available.len(), |index| index + 1);
        if take > MAX_LINE - used || (end.is_none() && take == MAX_LINE - used) {
            // Reply once without holding a lock while an undelimited line arrives.
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "IPC line too long",
            ));
        }
        line[used..used + take].copy_from_slice(&available[..take]);
        used += take;
        stream.consume(take);
        if end.is_some() {
            return Ok(Some(match &line[..used] {
                b"BUSY\n" => Command::Busy,
                b"IDLE\n" => Command::Idle,
                _ => Command::Invalid,
            }));
        }
    }
}
