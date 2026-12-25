use crate::{
    config::Service,
    ipc::Ipc,
    process::{self, Group, ReservedPorts, Target},
    proxy,
    status::{Snapshot, State, Status},
};
use std::{collections::VecDeque, future::pending, io, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};

struct Waiting {
    stream: TcpStream,
    deadline: Instant,
}

struct Generation {
    id: u64,
    target: Target,
    group: Option<Group>,
    helper: Option<Group>,
    ipc: Ipc,
    relays: JoinSet<()>,
}

impl Generation {
    fn relay(&mut self, stream: TcpStream, timeout: Duration) {
        self.relays
            .spawn(proxy::relay(stream, self.target.port(), timeout));
    }
}

pub struct Supervisor {
    service: Service,
    listener: Option<TcpListener>,
    shutdown: watch::Receiver<()>,
    reserved: ReservedPorts,
    waiting: VecDeque<Waiting>,
    generation: u64,
    accept_after: Instant,
    status: Option<Status>,
}

impl Supervisor {
    pub fn new(
        service: Service,
        listener: TcpListener,
        shutdown: watch::Receiver<()>,
        reserved: ReservedPorts,
        status: Option<Status>,
    ) -> Self {
        Self {
            service,
            listener: Some(listener),
            shutdown,
            reserved,
            waiting: VecDeque::new(),
            generation: 0,
            accept_after: Instant::now(),
            status,
        }
    }

    pub async fn run(mut self) -> io::Result<()> {
        loop {
            expire_waiting(&mut self.waiting);
            if self.listener.is_none() || self.shutdown.has_changed().unwrap_or(true) {
                return Ok(());
            }
            if let Some(status) = &self.status {
                status.publish(Snapshot::default());
            }
            // STOPPED. No deadline or background task until demand arrives.
            if self.waiting.is_empty() {
                tokio::select! {
                    _ = self.shutdown.changed() => return Ok(()),
                    result = accept(&self.listener, self.accept_after) => self.enqueue(result),
                }
                continue;
            }

            let startup_deadline = Instant::now() + self.service.startup_timeout;
            let mut generation = match self.spawn() {
                Ok(generation) => generation,
                Err(error) => {
                    self.failure("start_failed");
                    eprintln!("{}: could not start backend: {error}", self.service.name);
                    self.waiting.clear();
                    continue;
                }
            };

            // STARTING and RUNNING share only this generation's resources.
            // Completion from its relays or IPC peers cannot reach the next one.
            match self.starting(&mut generation, startup_deadline).await {
                Ok(true) => {
                    while let Some(client) = self.waiting.pop_front() {
                        generation.relay(client.stream, self.service.startup_timeout);
                    }
                    if let Err(error) = self.running(&mut generation).await {
                        eprintln!("{}: backend monitoring failed: {error}", self.service.name);
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    self.failure(if error.kind() == io::ErrorKind::TimedOut {
                        "startup_timeout"
                    } else {
                        "startup_failed"
                    });
                    eprintln!(
                        "{}: generation {} startup failed: {error}",
                        self.service.name, generation.id
                    );
                    self.waiting.clear();
                }
            }

            let port = generation.target.port();
            if let Err(error) = self.stopping(generation).await {
                // FAILED. Keep the public listener to reject demand and do not
                // start another generation with an unconfirmed cleanup.
                eprintln!(
                    "{}: cleanup failed, restart after checking the service: {error}",
                    self.service.name
                );
                self.waiting.clear();
                self.failure("cleanup_failed");
                if let Some(status) = &self.status {
                    status.publish(Snapshot {
                        state: State::Failed,
                        backend_port: Some(port),
                        ..Snapshot::default()
                    });
                }
                self.reject_until_shutdown().await;
                return Err(error);
            }
        }
    }

    fn spawn(&mut self) -> io::Result<Generation> {
        let target = Target::select(self.service.target, &self.reserved)
            .map_err(|error| io::Error::other(format!("backend port unavailable: {error}")))?;
        let ipc = Ipc::new()?;
        let group = Group::spawn(
            &self.service,
            &self.service.command,
            target.port(),
            ipc.path(),
        )?;
        self.generation += 1;
        eprintln!(
            "{}: started generation {} on 127.0.0.1:{}",
            self.service.name,
            self.generation,
            target.port()
        );
        Ok(Generation {
            id: self.generation,
            target,
            group: Some(group),
            helper: None,
            ipc,
            relays: JoinSet::new(),
        })
    }

    async fn starting(
        &mut self,
        generation: &mut Generation,
        deadline: Instant,
    ) -> io::Result<bool> {
        let service = &self.service;
        let path = generation.ipc.path().to_path_buf();
        let readiness = proxy::ready(
            service,
            generation.target.port(),
            &path,
            &mut generation.helper,
            deadline,
        );
        let timeout = sleep_until(deadline);
        tokio::pin!(readiness, timeout);
        loop {
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Starting,
                    backend_port: Some(generation.target.port()),
                    managed_pid: generation.group.as_ref().and_then(Group::pid),
                    queued_clients: self.waiting.len(),
                    busy_locks: generation.ipc.busy_count(),
                    ..Snapshot::default()
                });
            }
            tokio::select! {
                _ = self.shutdown.changed() => {
                    self.listener.take();
                    self.waiting.clear();
                    return Ok(false);
                }
                result = wait_exit(&mut generation.group) => {
                    result?;
                    if service.foreground {
                        return Err(io::Error::other("backend exited before readiness"));
                    }
                    let status = generation.group.as_mut().unwrap().reap_launcher().await?;
                    generation.group.take();
                    if !status.success() {
                        return Err(io::Error::other(format!("launcher failed: {status}")));
                    }
                }
                () = &mut timeout => {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "backend readiness deadline expired"));
                }
                result = &mut readiness, if service.foreground || generation.group.is_none() => {
                    result?;
                    if Instant::now() >= deadline {
                        return Err(io::Error::new(io::ErrorKind::TimedOut, "backend readiness deadline expired"));
                    }
                    if let Some(group) = &generation.group && group.exited()? {
                        return Err(io::Error::other("backend exited before readiness"));
                    }
                    return Ok(true);
                }
                result = accept(&self.listener, self.accept_after) => {
                    if let Some(stream) = admit(result, self.waiting.len(), service, &mut self.accept_after) {
                        self.waiting.push_back(Waiting {
                            stream,
                            deadline: Instant::now() + service.startup_timeout,
                        });
                    }
                }
                () = generation.ipc.next() => {
                    if let Some((reply, accepted)) = generation.ipc.apply(false) {
                        let _ = reply.send(accepted);
                    }
                }
            }
        }
    }

    async fn running(&mut self, generation: &mut Generation) -> io::Result<()> {
        let mut idle = None;
        let service = &self.service;
        let port = generation.target.port();
        let path = generation.ipc.path().to_path_buf();
        let health = proxy::monitor(service, port, &path, &mut generation.helper);
        tokio::pin!(health);
        loop {
            let quiescent = generation.relays.is_empty() && !generation.ipc.is_busy();
            update_idle(&mut idle, quiescent, self.service.idle);
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Running,
                    backend_port: Some(port),
                    managed_pid: generation.group.as_ref().and_then(Group::pid),
                    active_clients: generation.relays.len(),
                    busy_locks: generation.ipc.busy_count(),
                    idle_at: idle,
                    ..Snapshot::default()
                });
            }
            tokio::select! {
                _ = self.shutdown.changed() => {
                    self.listener.take();
                    self.waiting.clear();
                    return Ok(());
                }
                result = wait_exit(&mut generation.group) => {
                    if let Err(error) = result {
                        self.failure("monitor_failed");
                        return Err(error);
                    }
                    self.failure("backend_exited");
                    eprintln!("{}: generation {} exited while running", self.service.name, generation.id);
                    return Ok(());
                }
                result = &mut health => {
                    if result.is_err() {
                        self.failure("health_failed");
                    }
                    return result;
                }
                result = accept(&self.listener, self.accept_after) => {
                    if let Some(stream) = admit(result, generation.relays.len(), service, &mut self.accept_after) {
                        generation.relays.spawn(proxy::relay(stream, port, service.startup_timeout));
                    }
                }
                Some(_) = generation.relays.join_next() => {}
                () = generation.ipc.next() => {
                    if let Some((reply, accepted)) = generation.ipc.apply(false) {
                        let quiescent = generation.relays.is_empty() && !generation.ipc.is_busy();
                        update_idle(&mut idle, quiescent, self.service.idle);
                        let _ = reply.send(accepted);
                    }
                }
                () = at(idle) => {
                    if generation.relays.is_empty() && !generation.ipc.is_busy() {
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn stopping(&mut self, mut generation: Generation) -> io::Result<()> {
        eprintln!(
            "{}: stopping generation {}",
            self.service.name, generation.id
        );
        let managed_pid = generation.group.as_ref().and_then(Group::pid);
        let port = generation.target.port();
        if let Some(status) = &self.status {
            status.publish(Snapshot {
                state: State::Stopping,
                backend_port: Some(port),
                managed_pid,
                active_clients: generation.relays.len(),
                queued_clients: self.waiting.len(),
                busy_locks: generation.ipc.busy_count(),
                ..Snapshot::default()
            });
        }
        generation.relays.shutdown().await;

        let path = generation.ipc.path().to_path_buf();
        let result = {
            let service = &self.service;
            let stop = async {
                let health_cleanup = process::cancel(&mut generation.helper).await;
                process::stop(
                    &mut generation.group,
                    service,
                    generation.target.port(),
                    &path,
                )
                .await?;
                health_cleanup
            };
            // The stop future borrows config; admission and shutdown here only
            // mutate the listener, deadlines and waiting queue.
            tokio::pin!(stop);
            loop {
                expire_waiting(&mut self.waiting);
                if let Some(status) = &self.status {
                    status.publish(Snapshot {
                        state: State::Stopping,
                        backend_port: Some(port),
                        managed_pid,
                        queued_clients: self.waiting.len(),
                        busy_locks: generation.ipc.busy_count(),
                        ..Snapshot::default()
                    });
                }
                tokio::select! {
                    result = &mut stop => break result,
                    _ = self.shutdown.changed(), if self.listener.is_some() => {
                        self.listener.take();
                        self.waiting.clear();
                    }
                    result = accept(&self.listener, self.accept_after) => {
                        if let Some(stream) = admit(result, self.waiting.len(), service, &mut self.accept_after) {
                            self.waiting.push_back(Waiting {
                                stream,
                                deadline: Instant::now() + service.startup_timeout,
                            });
                        }
                    }
                    () = at(self.waiting.front().map(|client| client.deadline)) => {}
                    () = generation.ipc.next() => {
                        if let Some((reply, accepted)) = generation.ipc.apply(true) {
                            let _ = reply.send(accepted);
                        }
                    }
                }
            }
        };
        let ipc = generation.ipc.close().await;
        if result.is_err() || ipc.is_err() {
            generation.target.keep_reserved();
        }
        result?;
        ipc?;
        eprintln!(
            "{}: stopped generation {}",
            self.service.name, generation.id
        );
        Ok(())
    }

    async fn reject_until_shutdown(&mut self) {
        while self.listener.is_some() && self.shutdown.has_changed().is_ok_and(|changed| !changed) {
            tokio::select! {
                _ = self.shutdown.changed() => self.close_listener(),
                result = accept(&self.listener, self.accept_after) => { self.admit(result, self.service.max_connections); }
            }
        }
    }

    fn failure(&self, category: &'static str) {
        if let Some(status) = &self.status {
            status.failure(category);
        }
    }

    fn admit(&mut self, result: io::Result<TcpStream>, used: usize) -> Option<TcpStream> {
        admit(result, used, &self.service, &mut self.accept_after)
    }

    fn enqueue(&mut self, result: io::Result<TcpStream>) {
        if let Some(stream) = self.admit(result, self.waiting.len()) {
            self.waiting.push_back(Waiting {
                stream,
                deadline: Instant::now() + self.service.startup_timeout,
            });
        }
    }

    fn close_listener(&mut self) {
        self.listener.take();
        self.waiting.clear();
    }
}

fn admit(
    result: io::Result<TcpStream>,
    used: usize,
    service: &Service,
    accept_after: &mut Instant,
) -> Option<TcpStream> {
    match result {
        Ok(stream) => (used < service.max_connections).then_some(stream),
        Err(error) => {
            eprintln!("{}: TCP accept failed: {error}", service.name);
            *accept_after = Instant::now() + Duration::from_secs(1);
            None
        }
    }
}

async fn accept(listener: &Option<TcpListener>, after: Instant) -> io::Result<TcpStream> {
    match listener {
        Some(listener) => {
            if Instant::now() < after {
                sleep_until(after).await;
            }
            listener.accept().await.map(|(stream, _)| stream)
        }
        None => pending().await,
    }
}

async fn at(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}

fn update_idle(deadline: &mut Option<Instant>, quiescent: bool, idle: Duration) {
    if quiescent {
        deadline.get_or_insert_with(|| Instant::now() + idle);
    } else {
        *deadline = None;
    }
}

fn expire_waiting(waiting: &mut VecDeque<Waiting>) {
    let now = Instant::now();
    while waiting.front().is_some_and(|client| client.deadline <= now) {
        waiting.pop_front();
    }
}

async fn wait_exit(group: &mut Option<Group>) -> io::Result<()> {
    match group {
        Some(group) => group.wait_exit().await,
        None => pending().await,
    }
}
