use crate::{
    config::{LOOPBACK, Service},
    runtime,
};
use nix::{
    errno::Errno,
    libc,
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use socket2::{Domain, Socket, Type};
use std::{
    collections::{HashMap, HashSet},
    io::{self, ErrorKind},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    process::{Child, Command},
    signal::unix::{self, SignalKind},
    time::{Instant, sleep, timeout_at},
};

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

pub fn backend(port: u16) -> SocketAddr {
    (LOOPBACK, port).into()
}

fn reserve(port: u16) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    socket.set_reuse_address(true)?;
    socket.bind(&backend(port).into())?;
    Ok(socket)
}

#[derive(Default)]
pub struct PortReservations {
    pub configured: HashSet<u16>,
    pub active: HashMap<u16, String>,
}

pub type ReservedPorts = Arc<Mutex<PortReservations>>;

pub struct Target {
    port: u16,
    reservation: Option<ReservedPorts>,
}

impl Target {
    pub fn select(service: &Service, reserved: &ReservedPorts) -> io::Result<Self> {
        let mut ports = reserved.lock().unwrap();
        if let Some(port) = service.target {
            if ports.active.contains_key(&port) {
                return Err(io::Error::new(ErrorKind::AddrInUse, "target is reserved"));
            }
            reserve(port)?.listen(1)?;
            ports.active.insert(port, service.name.clone());
            return Ok(Self {
                port,
                reservation: Some(reserved.clone()),
            });
        }

        // Hold both the rejected temporary sockets and logical reservations.
        // The latter prevent two of our own starting generations sharing a
        // target after the socket has been released for the backend's bind.
        let mut skipped = Vec::new();
        for _ in 0..32 {
            let socket = reserve(0)?;
            let port = socket.local_addr()?.as_socket_ipv4().unwrap().port();
            if !ports.configured.contains(&port) && !ports.active.contains_key(&port) {
                socket.listen(1)?;
                ports.active.insert(port, service.name.clone());
                return Ok(Self {
                    port,
                    reservation: Some(reserved.clone()),
                });
            }
            skipped.push(socket);
        }
        Err(io::Error::other(
            "could not select an unreserved backend port",
        ))
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn keep_reserved(&mut self) {
        self.reservation = None;
    }
}

impl Drop for Target {
    fn drop(&mut self) {
        if let Some(ports) = &self.reservation {
            ports.lock().unwrap().active.remove(&self.port);
        }
    }
}

pub struct Group {
    child: Child,
    sigchld: unix::Signal,
    kill_sent: bool,
    record: PathBuf,
}

impl Group {
    pub fn spawn(
        service: &Service,
        args: &[String],
        target: u16,
        ipc: &Path,
        record: &Path,
    ) -> io::Result<Self> {
        let sigchld = unix::signal(SignalKind::child())?;
        let mut command = Command::new(&args[0]);
        command
            .args(&args[1..])
            .envs(&service.env)
            .env("PORT", target.to_string())
            .env("HOST", LOOPBACK.to_string())
            .env("LAZY_SOCKET", ipc)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .process_group(0);
        if let Some(cwd) = &service.cwd {
            command.current_dir(cwd);
        }
        runtime::prepare_group(record)?;
        let child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                std::fs::remove_file(record)?;
                return Err(error);
            }
        };
        if let Err(error) = runtime::record_group(record, child.id().unwrap()) {
            eprintln!(
                "{}: could not record process identity: {error}",
                service.name
            );
        }
        Ok(Self {
            child,
            sigchld,
            kill_sent: false,
            record: record.to_owned(),
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    fn leader(&self) -> io::Result<Pid> {
        self.child
            .id()
            .map(|pid| Pid::from_raw(pid as i32))
            .ok_or_else(|| io::Error::other("process group leader already reaped"))
    }

    pub fn exited(&self) -> io::Result<bool> {
        let pid = self.leader()?;
        // Observe exit without reaping: the unreaped leader pins its numeric
        // PID while we signal any remaining members of the process group.
        // SAFETY: waitid writes to a valid, zero-initialized siginfo_t.
        unsafe {
            let mut info: libc::siginfo_t = std::mem::zeroed();
            let flags = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
            loop {
                match Errno::result(libc::waitid(
                    libc::P_PID,
                    pid.as_raw() as libc::id_t,
                    &mut info,
                    flags,
                )) {
                    Ok(_) => return Ok(info.si_pid() != 0),
                    Err(Errno::EINTR) => continue,
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }

    pub async fn wait_exit(&mut self) -> io::Result<()> {
        while !self.exited()? {
            self.sigchld
                .recv()
                .await
                .ok_or_else(|| io::Error::other("SIGCHLD listener closed"))?;
        }
        Ok(())
    }

    pub async fn reap_launcher(&mut self) -> io::Result<ExitStatus> {
        self.wait_exit().await?;
        let status = self.child.wait().await?;
        std::fs::remove_file(&self.record)?;
        Ok(status)
    }

    fn signal(&self, signal: Signal) -> io::Result<()> {
        // Prove the leader is still our child even if it has already exited.
        self.exited()?;
        match killpg(self.leader()?, signal) {
            Ok(()) | Err(Errno::ESRCH) => Ok(()),
            #[cfg(target_os = "macos")]
            Err(Errno::EPERM) if self.exited()? && darwin_group_exited(self.leader()?) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn kill_and_reap(&mut self, deadline: Instant) -> io::Result<ExitStatus> {
        // The wait may be cancelled by the supervisor's startup deadline.
        // Remember successful delivery so cleanup only resumes reaping.
        let signalled = if self.kill_sent {
            Ok(())
        } else {
            self.signal(Signal::SIGKILL)
        };
        self.kill_sent = signalled.is_ok();
        let status = timeout_at(deadline, self.child.wait()).await;
        signalled?;
        let status = status??;
        std::fs::remove_file(&self.record)?;
        Ok(status)
    }
}

#[cfg(target_os = "macos")]
fn darwin_group_exited(leader: Pid) -> bool {
    // XNU's POSIX killpg can report EPERM for a group of zombies. Confirm
    // group membership and exit status while the unreaped leader pins its ID.
    // These queries are only a fallback for ambiguous errors at stop time.
    const PROC_PGRP_ONLY: u32 = 2;
    let mut pids = [0 as libc::pid_t; 64];
    let capacity = std::mem::size_of_val(&pids) as i32;
    // SAFETY: libproc receives a writable array and its full size in bytes.
    let bytes = unsafe {
        libc::proc_listpids(
            PROC_PGRP_ONLY,
            leader.as_raw() as u32,
            pids.as_mut_ptr().cast(),
            capacity,
        )
    };
    if bytes <= 0 || bytes >= capacity || bytes % size_of::<libc::pid_t>() as i32 != 0 {
        return false;
    }
    let members = &pids[..bytes as usize / size_of::<libc::pid_t>()];
    members.contains(&leader.as_raw())
        && members.iter().all(|&pid| {
            if pid == leader.as_raw() {
                return true;
            }
            // SAFETY: proc_pidinfo gets a writable buffer of the size required
            // for its fixed-layout PROC_PIDTBSDINFO response.
            unsafe {
                let mut info: libc::proc_bsdinfo = std::mem::zeroed();
                let size = size_of::<libc::proc_bsdinfo>() as i32;
                let bytes = libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTBSDINFO,
                    0,
                    (&mut info as *mut libc::proc_bsdinfo).cast(),
                    size,
                );
                (bytes == size
                    && (info.pbi_status == libc::SZOMB || info.pbi_pgid != leader.as_raw() as u32))
                    || (bytes == 0 && Errno::last() == Errno::ESRCH)
            }
        })
}

// Keep the helper in the caller's slot so dropping the execution future
// (on idle, shutdown or process exit) leaves a handle for explicit cleanup.
pub async fn execute(
    helper: &mut Option<Group>,
    service: &Service,
    args: &[String],
    target: u16,
    ipc: &Path,
    deadline: Instant,
    record: &Path,
) -> io::Result<()> {
    *helper = Some(Group::spawn(service, args, target, ipc, record)?);
    let group = helper.as_mut().unwrap();
    let exited = timeout_at(deadline, group.wait_exit()).await;
    let status = group.kill_and_reap(Instant::now() + CLEANUP_TIMEOUT).await;
    // A reaped group must never be signalled again.
    if status.is_ok() {
        helper.take();
    }
    let status = status?;
    exited.map_err(|_| io::Error::other("command timed out"))??;
    if !status.success() {
        return Err(io::Error::other(format!("command failed: {status}")));
    }
    Ok(())
}

pub async fn cancel(helper: &mut Option<Group>) -> io::Result<()> {
    if let Some(mut group) = helper.take() {
        group
            .kill_and_reap(Instant::now() + CLEANUP_TIMEOUT)
            .await?;
    }
    Ok(())
}

pub async fn stop(
    group: &mut Option<Group>,
    service: &Service,
    target: u16,
    ipc: &Path,
    record: &Path,
) -> io::Result<()> {
    // A detached launcher may still be running after interrupted startup.
    // Cancel it before invoking stop, so it cannot start the backend later.
    let launcher = if service.foreground {
        Ok(())
    } else if let Some(mut launcher) = group.take() {
        match launcher.exited() {
            Ok(true) => launcher.reap_launcher().await.map(|_| ()),
            Ok(false) => launcher
                .kill_and_reap(Instant::now() + CLEANUP_TIMEOUT)
                .await
                .map(|_| ()),
            Err(error) => Err(error),
        }
    } else {
        Ok(())
    };
    let deadline = Instant::now() + service.stop_timeout;
    let orderly = if let Some(args) = &service.stop {
        custom_stop(args, group.as_mut(), service, target, ipc, deadline, record).await
    } else {
        let group = group.as_mut().unwrap();
        match group.signal(Signal::SIGTERM) {
            Ok(()) => match timeout_at(deadline, group.wait_exit()).await {
                Ok(result) => result,
                Err(_) => {
                    eprintln!("{}: stop deadline expired, sending SIGKILL", service.name);
                    Ok(())
                }
            },
            Err(error) => Err(error),
        }
    };

    let reaped = cancel(group).await;
    launcher?;
    orderly?;
    reaped?;
    confirm_stopped(target).await
}

pub async fn confirm_stopped(target: u16) -> io::Result<()> {
    let cleanup = Instant::now() + CLEANUP_TIMEOUT;
    loop {
        // TIME_WAIT can prevent binding after a clean stop. Check for an
        // actual listener here, and keep the stricter bind check before spawn.
        match timeout_at(cleanup, TcpStream::connect(backend(target))).await {
            Ok(Err(error)) if error.kind() == ErrorKind::ConnectionRefused => return Ok(()),
            Ok(Ok(_)) if Instant::now() < cleanup => sleep(Duration::from_millis(20)).await,
            Ok(Err(error)) => {
                return Err(io::Error::other(format!(
                    "could not check backend {target} after stop: {error}"
                )));
            }
            _ => {
                return Err(io::Error::other(format!(
                    "backend {target} did not confirm shutdown"
                )));
            }
        }
    }
}

async fn custom_stop(
    args: &[String],
    group: Option<&mut Group>,
    service: &Service,
    target: u16,
    ipc: &Path,
    deadline: Instant,
    record: &Path,
) -> io::Result<()> {
    let mut helper = None;
    let result = execute(&mut helper, service, args, target, ipc, deadline, record).await;
    let cleanup = cancel(&mut helper).await;
    result
        .and(cleanup)
        .map_err(|error| io::Error::other(format!("stop command failed: {error}")))?;
    if let Some(group) = group {
        timeout_at(deadline, group.wait_exit())
            .await
            .map_err(|_| io::Error::other("managed process still alive after stop command"))??;
    }
    Ok(())
}
