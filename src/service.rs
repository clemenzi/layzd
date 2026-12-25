use crate::{
    config::Service,
    dependency::{Dependency, Requests},
    ipc::Ipc,
    process::{self, Group, ReservedPorts, Target},
    proxy,
    runtime::{GenerationRecord, Runtime},
    status::{Snapshot, State, Status},
};
use std::{collections::VecDeque, future::pending, io, sync::Arc, time::Duration};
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
    record: GenerationRecord,
    dependencies: JoinSet<()>,
    dependents: watch::Sender<()>,
}

impl Generation {
    fn relay(&mut self, stream: TcpStream, timeout: Duration) {
        self.relays
            .spawn(proxy::relay(stream, self.target.port(), timeout));
    }
}

#[derive(Clone)]
pub struct Configuration {
    pub service: Arc<Service>,
    pub listener: Arc<TcpListener>,
    pub dependencies: Vec<Dependency>,
}

enum RunEnd {
    Normal,
    UnexpectedExit,
}

pub struct Supervisor {
    service: Arc<Service>,
    listener: Option<Arc<TcpListener>>,
    updates: watch::Receiver<Option<Configuration>>,
    reserved: ReservedPorts,
    dependencies: Vec<Dependency>,
    requests: Requests,
    waiting: VecDeque<Waiting>,
    generation: u64,
    accept_after: Instant,
    runtime: Arc<Runtime>,
    blocked: Option<io::Error>,
    failure_delay: Duration,
    cooldown_until: Option<Instant>,
    status: Option<Status>,
}

impl Supervisor {
    pub fn new(
        configuration: Configuration,
        updates: watch::Receiver<Option<Configuration>>,
        reserved: ReservedPorts,
        runtime: Arc<Runtime>,
        blocked: Option<io::Error>,
        requests: Requests,
        status: Option<Status>,
    ) -> Self {
        Self {
            service: configuration.service,
            listener: Some(configuration.listener),
            updates,
            reserved,
            dependencies: configuration.dependencies,
            requests,
            waiting: VecDeque::new(),
            generation: 0,
            accept_after: Instant::now(),
            runtime,
            blocked,
            failure_delay: Duration::ZERO,
            cooldown_until: None,
            status,
        }
    }

    pub async fn run(mut self) -> io::Result<()> {
        if let Some(error) = self.blocked.take() {
            self.failure("recovery_blocked");
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Failed,
                    ..Snapshot::default()
                });
            }
            self.reject_until_shutdown().await;
            return Err(error);
        }
        loop {
            expire_waiting(&mut self.waiting);
            self.requests.prune();
            let Some(configuration) = self.updates.borrow_and_update().clone() else {
                return Ok(());
            };
            // A generation uses one immutable configuration through cleanup.
            self.service = configuration.service;
            self.dependencies = configuration.dependencies;
            self.listener = Some(configuration.listener);
            self.waiting.truncate(self.service.max_connections);
            // COOLDOWN. Reject demand until the deadline, then wait for fresh demand.
            if let Some(deadline) = self.cooldown_until {
                if let Some(status) = &self.status {
                    status.publish(Snapshot {
                        state: State::Cooldown,
                        cooldown_until: Some(deadline),
                        ..Snapshot::default()
                    });
                }
                self.reject_during_cooldown(deadline).await;
                self.cooldown_until = None;
                continue;
            }
            if let Some(status) = &self.status {
                status.publish(Snapshot::default());
            }
            // STOPPED. No deadline or background task until demand arrives.
            if self.waiting.is_empty() && self.requests.is_empty() {
                tokio::select! {
                    biased;
                    _ = self.updates.changed() => {},
                    result = accept(&self.listener, self.accept_after) => self.enqueue(result),
                    request = self.requests.next() => self.requests.queue(request),
                }
                continue;
            }

            let startup_deadline = Instant::now() + self.service.startup_timeout;
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Starting,
                    queued_clients: self.waiting.len(),
                    ..Snapshot::default()
                });
            }
            let mut dependencies = JoinSet::new();
            match self
                .acquire_dependencies(&mut dependencies, startup_deadline)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    dependencies.shutdown().await;
                    continue;
                }
                Err(error) => {
                    self.failure("dependency_failed");
                    eprintln!("{}: dependency startup failed: {error}", self.service.name);
                    self.waiting.clear();
                    self.requests.reject();
                    dependencies.shutdown().await;
                    self.record_failure();
                    continue;
                }
            }
            let mut generation = match self.spawn(dependencies) {
                Ok(generation) => generation,
                Err(error) => {
                    self.failure("start_failed");
                    eprintln!("{}: could not start backend: {error}", self.service.name);
                    self.waiting.clear();
                    self.record_failure();
                    self.requests.reject();
                    continue;
                }
            };

            // STARTING and RUNNING share only this generation's resources.
            // Completion from its relays or IPC peers cannot reach the next one.
            let failed = match self.starting(&mut generation, startup_deadline).await {
                Ok(true) => {
                    self.requests.ready(&generation.dependents);
                    while let Some(client) = self.waiting.pop_front() {
                        generation.relay(client.stream, self.service.startup_timeout);
                    }
                    let ready_at = Instant::now();
                    let result = self.running(&mut generation).await;
                    if ready_at.elapsed() >= self.service.failure_cooldown_reset {
                        self.failure_delay = Duration::ZERO;
                    }
                    match result {
                        Ok(RunEnd::Normal) => false,
                        Ok(RunEnd::UnexpectedExit) => true,
                        Err(error) => {
                            eprintln!("{}: backend monitoring failed: {error}", self.service.name);
                            true
                        }
                    }
                }
                Ok(false) => false,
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
                    self.requests.reject();
                    true
                }
            };

            let port = generation.target.port();
            generation.dependents.send_replace(());
            let reject = failed && !self.service.failure_cooldown.is_zero();
            if let Err(error) = self.stopping(generation, reject).await {
                // FAILED. Keep the public listener to reject demand and do not
                // start another generation with an unconfirmed cleanup.
                eprintln!(
                    "{}: cleanup failed, restart after checking the service: {error}",
                    self.service.name
                );
                self.waiting.clear();
                self.requests.reject();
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
            if failed {
                self.record_failure();
            }
        }
    }

    fn record_failure(&mut self) {
        if self.service.failure_cooldown.is_zero() {
            return;
        }
        self.failure_delay = if self.failure_delay.is_zero() {
            self.service.failure_cooldown
        } else {
            self.failure_delay
                .saturating_mul(2)
                .min(self.service.failure_cooldown_max)
        };
        self.cooldown_until = Some(Instant::now() + self.failure_delay);
        eprintln!(
            "{}: startup cooldown for {}s",
            self.service.name,
            self.failure_delay.as_secs()
        );
    }

    async fn reject_during_cooldown(&mut self, deadline: Instant) {
        self.requests.reject();
        loop {
            tokio::select! {
                biased;
                _ = self.updates.changed() => {
                    if !update_listener(&mut self.listener, &mut self.updates) {
                        return;
                    }
                }
                () = sleep_until(deadline) => { self.requests.reject(); return; },
                _ = self.requests.next() => {},
                result = accept(&self.listener, self.accept_after) => {
                    self.admit(result, self.service.max_connections);
                }
            }
        }
    }

    async fn acquire_dependencies(
        &mut self,
        leases: &mut JoinSet<()>,
        deadline: Instant,
    ) -> io::Result<bool> {
        let cancelled = self.requests.cancelled.clone();
        for dependency in &self.dependencies {
            let acquisition = dependency.acquire();
            tokio::pin!(acquisition);
            loop {
                self.requests.prune();
                if let Some(status) = &self.status {
                    status.publish(Snapshot {
                        state: State::Starting,
                        queued_clients: self.waiting.len(),
                        ..Snapshot::default()
                    });
                }
                if self.waiting.is_empty() && self.requests.is_empty() {
                    return Ok(false);
                }
                tokio::select! {
                    _ = self.updates.changed() => {
                        if !update_listener(&mut self.listener, &mut self.updates) {
                            self.waiting.clear();
                            self.requests.reject();
                            return Ok(false);
                        }
                    }
                    () = sleep_until(deadline) => return Err(io::Error::new(io::ErrorKind::TimedOut, "dependency readiness deadline expired")),
                    Some(_) = leases.join_next() => return Err(io::Error::other("dependency exited during startup")),
                    result = &mut acquisition => {
                        let mut lease = result?;
                        // The task keeps the lease alive until cleanup of this generation.
                        leases.spawn(async move {
                            let _ = lease.changed().await;
                        });
                        break;
                    }
                    result = accept(&self.listener, self.accept_after) => {
                        if let Some(stream) = admit(result, self.waiting.len(), &self.service, &mut self.accept_after) {
                            self.waiting.push_back(Waiting {
                                stream,
                                deadline: Instant::now() + self.service.startup_timeout,
                            });
                        }
                    }
                    request = self.requests.next() => self.requests.queue(request),
                    () = cancelled.notified() => {}
                }
            }
        }
        self.requests.prune();
        if self.waiting.is_empty() && self.requests.is_empty() {
            return Ok(false);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "dependency readiness deadline expired",
            ));
        }
        if leases.try_join_next().is_some() {
            return Err(io::Error::other("dependency exited during startup"));
        }
        Ok(true)
    }

    fn spawn(&mut self, dependencies: JoinSet<()>) -> io::Result<Generation> {
        let target = Target::select(&self.service, &self.reserved)
            .map_err(|error| io::Error::other(format!("backend port unavailable: {error}")))?;
        let (ipc, record) = Ipc::new(&self.service, target.port(), &self.runtime)?;
        let group = Group::spawn(
            &self.service,
            &self.service.command,
            target.port(),
            ipc.path(),
            &record.backend(),
        );
        let group = match group {
            Ok(group) => group,
            Err(error) => {
                ipc.discard()?;
                record.remove()?;
                return Err(error);
            }
        };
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
            record,
            dependencies,
            dependents: watch::channel(()).0,
        })
    }

    async fn starting(
        &mut self,
        generation: &mut Generation,
        deadline: Instant,
    ) -> io::Result<bool> {
        let service = &self.service;
        let path = generation.ipc.path().to_path_buf();
        let record = generation.record.helper();
        let readiness = proxy::ready(
            service,
            generation.target.port(),
            &path,
            &mut generation.helper,
            deadline,
            &record,
        );
        let timeout = sleep_until(deadline);
        tokio::pin!(readiness, timeout);
        let cancelled = self.requests.cancelled.clone();
        loop {
            self.requests.prune();
            if self.waiting.is_empty() && self.requests.is_empty() {
                return Ok(false);
            }
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Starting,
                    backend_port: Some(generation.target.port()),
                    managed_pid: generation.group.as_ref().and_then(Group::pid),
                    queued_clients: self.waiting.len(),
                    busy_locks: generation.ipc.busy_count(),
                    dependency_references: Some(generation.dependents.clone()),
                    ..Snapshot::default()
                });
            }
            tokio::select! {
                _ = self.updates.changed() => {
                    if !update_listener(&mut self.listener, &mut self.updates) {
                        self.waiting.clear();
                        self.requests.reject();
                        return Ok(false);
                    }
                }
                Some(_) = generation.dependencies.join_next() => return Err(io::Error::other("dependency exited during startup")),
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
                request = self.requests.next() => self.requests.queue(request),
                () = cancelled.notified() => {},
                () = generation.ipc.next() => {
                    if let Some((reply, accepted)) = generation.ipc.apply(false) {
                        let _ = reply.send(accepted);
                    }
                }
            }
        }
    }

    async fn running(&mut self, generation: &mut Generation) -> io::Result<RunEnd> {
        let mut idle = None;
        let service = &self.service;
        let port = generation.target.port();
        let path = generation.ipc.path().to_path_buf();
        let record = generation.record.helper();
        let health = proxy::monitor(service, port, &path, &mut generation.helper, &record);
        tokio::pin!(health);
        loop {
            let referenced = generation.dependents.receiver_count() > 0;
            if self.listener.is_none() && !referenced {
                return Ok(RunEnd::Normal);
            }
            let quiescent =
                generation.relays.is_empty() && !generation.ipc.is_busy() && !referenced;
            update_idle(&mut idle, quiescent, self.service.idle);
            if let Some(status) = &self.status {
                status.publish(Snapshot {
                    state: State::Running,
                    backend_port: Some(port),
                    managed_pid: generation.group.as_ref().and_then(Group::pid),
                    active_clients: generation.relays.len(),
                    busy_locks: generation.ipc.busy_count(),
                    dependency_references: Some(generation.dependents.clone()),
                    idle_at: idle,
                    ..Snapshot::default()
                });
            }
            tokio::select! {
                _ = self.updates.changed(), if self.listener.is_some() => {
                    if !update_listener(&mut self.listener, &mut self.updates) {
                        self.waiting.clear();
                        self.requests.reject();
                        generation.relays.shutdown().await;
                    }
                }
                Some(_) = generation.dependencies.join_next() => {
                    self.failure("dependency_failed");
                    return Err(io::Error::other("dependency exited while running"));
                }
                () = generation.dependents.closed(), if referenced => {},
                request = self.requests.next() => {
                    if self.listener.is_some() {
                        let _ = request.send(generation.dependents.subscribe());
                    }
                }
                result = wait_exit(&mut generation.group) => {
                    if let Err(error) = result {
                        self.failure("monitor_failed");
                        return Err(error);
                    }
                    self.failure("backend_exited");
                    eprintln!("{}: generation {} exited while running", self.service.name, generation.id);
                    return Ok(RunEnd::UnexpectedExit);
                }
                result = &mut health => {
                    if result.is_err() {
                        self.failure("health_failed");
                    }
                    return result.map(|()| RunEnd::UnexpectedExit);
                }
                result = accept(&self.listener, self.accept_after) => {
                    if let Some(stream) = admit(result, generation.relays.len(), service, &mut self.accept_after) {
                        generation.relays.spawn(proxy::relay(stream, port, service.startup_timeout));
                    }
                }
                Some(_) = generation.relays.join_next() => {}
                () = generation.ipc.next() => {
                    if let Some((reply, accepted)) = generation.ipc.apply(false) {
                        let quiescent = generation.relays.is_empty() && !generation.ipc.is_busy() && generation.dependents.receiver_count() == 0;
                        update_idle(&mut idle, quiescent, self.service.idle);
                        let _ = reply.send(accepted);
                    }
                }
                () = at(idle) => {
                    if generation.relays.is_empty() && !generation.ipc.is_busy() && generation.dependents.receiver_count() == 0 {
                        return Ok(RunEnd::Normal);
                    }
                }
            }
        }
    }

    async fn stopping(&mut self, mut generation: Generation, reject: bool) -> io::Result<()> {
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
                dependency_references: Some(generation.dependents.clone()),
                ..Snapshot::default()
            });
        }
        generation.relays.shutdown().await;

        let path = generation.ipc.path().to_path_buf();
        let result = {
            let service = &self.service;
            let record = generation.record.stop_helper();
            let stop = async {
                let health_cleanup = process::cancel(&mut generation.helper).await;
                process::stop(
                    &mut generation.group,
                    service,
                    generation.target.port(),
                    &path,
                    &record,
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
                        dependency_references: Some(generation.dependents.clone()),
                        ..Snapshot::default()
                    });
                }
                tokio::select! {
                    result = &mut stop => break result,
                    _ = self.updates.changed(), if self.listener.is_some() => {
                        if !update_listener(&mut self.listener, &mut self.updates) {
                            self.waiting.clear();
                            self.requests.reject();
                        }
                    }
                    request = self.requests.next() => {
                        if self.listener.is_some() && !reject {
                            self.requests.queue(request);
                        }
                    }
                    result = accept(&self.listener, self.accept_after) => {
                        let used = if reject { service.max_connections } else { self.waiting.len() };
                        if let Some(stream) = admit(result, used, service, &mut self.accept_after) {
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
        let result = result.and_then(|_| generation.record.mark_clean());
        let ipc = generation.ipc.close().await;
        if result.is_err() || ipc.is_err() {
            generation.target.keep_reserved();
        }
        let result = result.and(ipc).and_then(|_| generation.record.remove());
        if result.is_ok() {
            eprintln!(
                "{}: stopped generation {}",
                self.service.name, generation.id
            );
        }
        generation.dependencies.shutdown().await;
        result
    }

    async fn reject_until_shutdown(&mut self) {
        while self.listener.is_some() {
            tokio::select! {
                _ = self.updates.changed() => { update_listener(&mut self.listener, &mut self.updates); },
                result = accept(&self.listener, self.accept_after) => { self.admit(result, self.service.max_connections); }
                _ = self.requests.next() => {}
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
}

fn update_listener(
    listener: &mut Option<Arc<TcpListener>>,
    updates: &mut watch::Receiver<Option<Configuration>>,
) -> bool {
    *listener = updates
        .borrow_and_update()
        .as_ref()
        .map(|config| config.listener.clone());
    listener.is_some()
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

async fn accept(listener: &Option<Arc<TcpListener>>, after: Instant) -> io::Result<TcpStream> {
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
