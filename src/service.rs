use crate::{
    config::Service,
    dependency::{Dependency, Requests},
    ipc::Ipc,
    process::{self, Group, ReservedPorts, Target},
    proxy,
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
    dependencies: JoinSet<()>,
    dependents: watch::Sender<()>,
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
    dependencies: Vec<Dependency>,
    requests: Requests,
    waiting: VecDeque<Waiting>,
    generation: u64,
    accept_after: Instant,
}

impl Supervisor {
    pub fn new(
        service: Service,
        listener: TcpListener,
        shutdown: watch::Receiver<()>,
        reserved: ReservedPorts,
        dependencies: Vec<Dependency>,
        requests: Requests,
    ) -> Self {
        Self {
            service,
            listener: Some(listener),
            shutdown,
            reserved,
            dependencies,
            requests,
            waiting: VecDeque::new(),
            generation: 0,
            accept_after: Instant::now(),
        }
    }

    pub async fn run(mut self) -> io::Result<()> {
        loop {
            expire_waiting(&mut self.waiting);
            self.requests.prune();
            if self.listener.is_none() || self.shutdown.has_changed().unwrap_or(true) {
                return Ok(());
            }
            // STOPPED. No deadline or background task until demand arrives.
            if self.waiting.is_empty() && self.requests.is_empty() {
                tokio::select! {
                    _ = self.shutdown.changed() => return Ok(()),
                    result = accept(&self.listener, self.accept_after) => self.enqueue(result),
                    request = self.requests.next() => self.requests.queue(request),
                }
                continue;
            }

            let startup_deadline = Instant::now() + self.service.startup_timeout;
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
                    eprintln!("{}: dependency startup failed: {error}", self.service.name);
                    self.waiting.clear();
                    self.requests.reject();
                    dependencies.shutdown().await;
                    continue;
                }
            }
            let mut generation = match self.spawn(dependencies) {
                Ok(generation) => generation,
                Err(error) => {
                    eprintln!("{}: could not start backend: {error}", self.service.name);
                    self.waiting.clear();
                    self.requests.reject();
                    continue;
                }
            };

            // STARTING and RUNNING share only this generation's resources.
            // Completion from its relays or IPC peers cannot reach the next one.
            match self.starting(&mut generation, startup_deadline).await {
                Ok(true) => {
                    self.requests.ready(&generation.dependents);
                    while let Some(client) = self.waiting.pop_front() {
                        generation.relay(client.stream, self.service.startup_timeout);
                    }
                    if let Err(error) = self.running(&mut generation).await {
                        eprintln!("{}: backend monitoring failed: {error}", self.service.name);
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    eprintln!(
                        "{}: generation {} startup failed: {error}",
                        self.service.name, generation.id
                    );
                    self.waiting.clear();
                    self.requests.reject();
                }
            }

            // Wake dependents immediately if this generation can no longer serve them.
            generation.dependents.send_replace(());
            if let Err(error) = self.stopping(generation).await {
                // FAILED. Keep the public listener to reject demand and do not
                // start another generation with an unconfirmed cleanup.
                eprintln!(
                    "{}: cleanup failed, restart after checking the service: {error}",
                    self.service.name
                );
                self.waiting.clear();
                self.requests.reject();
                self.reject_until_shutdown().await;
                return Err(error);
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
                if self.waiting.is_empty() && self.requests.is_empty() {
                    return Ok(false);
                }
                tokio::select! {
                    _ = self.shutdown.changed() => {
                        self.listener.take();
                        self.waiting.clear();
                        self.requests.reject();
                        return Ok(false);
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
        let readiness = proxy::ready(
            service,
            generation.target.port(),
            &path,
            &mut generation.helper,
            deadline,
        );
        let timeout = sleep_until(deadline);
        tokio::pin!(readiness, timeout);
        let cancelled = self.requests.cancelled.clone();
        loop {
            self.requests.prune();
            if self.waiting.is_empty() && self.requests.is_empty() {
                return Ok(false);
            }
            tokio::select! {
                _ = self.shutdown.changed() => {
                    self.listener.take();
                    self.waiting.clear();
                    self.requests.reject();
                    return Ok(false);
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

    async fn running(&mut self, generation: &mut Generation) -> io::Result<()> {
        let mut idle = None;
        let service = &self.service;
        let port = generation.target.port();
        let path = generation.ipc.path().to_path_buf();
        let health = proxy::monitor(service, port, &path, &mut generation.helper);
        tokio::pin!(health);
        loop {
            let referenced = generation.dependents.receiver_count() > 0;
            if self.listener.is_none() && !referenced {
                return Ok(());
            }
            let quiescent =
                generation.relays.is_empty() && !generation.ipc.is_busy() && !referenced;
            update_idle(&mut idle, quiescent, self.service.idle);
            tokio::select! {
                _ = self.shutdown.changed(), if self.listener.is_some() => {
                    self.listener.take();
                    self.waiting.clear();
                    self.requests.reject();
                    generation.relays.shutdown().await;
                }
                Some(_) = generation.dependencies.join_next() => {
                    return Err(io::Error::other("dependency exited while running"));
                }
                () = generation.dependents.closed(), if referenced => {},
                request = self.requests.next() => {
                    if self.listener.is_some() {
                        let _ = request.send(generation.dependents.subscribe());
                    }
                }
                result = wait_exit(&mut generation.group) => {
                    result?;
                    eprintln!("{}: generation {} exited while running", self.service.name, generation.id);
                    return Ok(());
                }
                result = &mut health => return result,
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
                tokio::select! {
                    result = &mut stop => break result,
                    _ = self.shutdown.changed(), if self.listener.is_some() => {
                        self.listener.take();
                        self.waiting.clear();
                        self.requests.reject();
                    }
                    request = self.requests.next() => {
                        if self.listener.is_some() {
                            self.requests.queue(request);
                        }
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
        let result = result.and(ipc);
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
        while self.listener.is_some() && self.shutdown.has_changed().is_ok_and(|changed| !changed) {
            tokio::select! {
                _ = self.shutdown.changed() => self.close_listener(),
                result = accept(&self.listener, self.accept_after) => { self.admit(result, self.service.max_connections); }
                _ = self.requests.next() => {}
            }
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
        self.requests.reject();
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
