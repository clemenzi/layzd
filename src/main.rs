mod config;
mod dependency;
mod ipc;
mod process;
mod proxy;
mod runtime;
mod service;
mod status;

use process::ReservedPorts;
use service::{Configuration, Supervisor};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io,
    process::ExitCode,
    sync::Arc,
};
use tokio::{
    net::{TcpListener, TcpSocket},
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
};

type Supervisors = BTreeMap<String, watch::Sender<Option<Configuration>>>;
type Tasks = JoinSet<(String, io::Result<()>)>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if let Err(error) = run().await {
        eprintln!("lazyd: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> io::Result<()> {
    let path = config::path()?;
    let config::Config {
        services,
        status_socket,
    } = config::load(&path)?;
    let runtime = Arc::new(runtime::Runtime::open(
        path.parent().unwrap().join("runtime"),
    )?);
    let reserved = ReservedPorts::default();
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut supervisors = Supervisors::new();
    let mut retiring = HashSet::new();
    let mut tasks = Tasks::new();

    let mut stale_ports = HashSet::new();
    let blocked = runtime.recover(&services, &mut stale_ports).await?;
    reserved.lock().unwrap().active.extend(
        stale_ports
            .into_iter()
            .map(|port| (port, String::from("<stale>"))),
    );
    let mut status_entries = None;
    let (status_shutdown, status_receiver) = watch::channel(());
    if let Some(path) = &status_socket {
        let server = status::Server::bind(path, &services)
            .await
            .map_err(|error| io::Error::new(error.kind(), format!("status socket: {error}")))?;
        status_entries = Some(server.entries());
        tasks.spawn(async move { (String::from("<status>"), server.run(status_receiver).await) });
    }
    let initial = stage(services, &supervisors, &retiring, &reserved, true)?;
    let mut support = Support {
        runtime,
        blocked,
        handles: HashMap::new(),
        status_entries,
    };
    commit(
        initial,
        &mut supervisors,
        &mut retiring,
        &reserved,
        &mut tasks,
        &mut support,
    );
    eprintln!("lazyd: ready ({} TCP listeners)", supervisors.len());
    let mut result = Ok(());
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            _ = hangup.recv() => {
                match config::load(&path).and_then(|candidate| {
                    if candidate.status_socket != status_socket {
                        return Err(io::Error::other("changing status_socket requires a restart"));
                    }
                    if status_socket.is_some() {
                        status::validate_size(&candidate.services)?;
                    }
                    stage(candidate.services, &supervisors, &retiring, &reserved, false)
                }) {
                    Ok(candidate) => {
                        commit(candidate, &mut supervisors, &mut retiring, &reserved, &mut tasks, &mut support);
                        eprintln!("lazyd: configuration reloaded ({} TCP listeners)", supervisors.len());
                    }
                    Err(error) => eprintln!("lazyd: configuration reload failed: {error}"),
                }
            }
            Some(completed) = tasks.join_next() => {
                match completed {
                    Ok((name, outcome)) if retiring.remove(&name) => {
                        if let Err(error) = outcome {
                            eprintln!("{name}: retired after failure: {error}");
                            support.blocked.insert(name, io::Error::other(error.to_string()));
                            result = Err(error);
                        }
                        continue;
                    }
                    Ok((_, Err(error))) => result = Err(error),
                    Err(error) => result = Err(io::Error::other(error)),
                    Ok(_) => result = Err(io::Error::other("supervisor exited unexpectedly")),
                }
                break;
            }
        }
    }
    eprintln!("lazyd: shutting down");
    status_shutdown.send_replace(());
    for sender in supervisors.values() {
        sender.send_replace(None);
    }
    while let Some(completed) = tasks.join_next().await {
        if let Err(error) = completed
            .map_err(io::Error::other)
            .and_then(|(_, result)| result)
        {
            result = Err(error);
        }
    }
    result
}

// Stage every new listener before updating any supervisor or port reservation.
// This is synchronous on the current-thread runtime, so generations cannot
// select a new target between validation, binding and commit.
fn stage(
    services: Vec<config::Service>,
    supervisors: &Supervisors,
    retiring: &HashSet<String>,
    reserved: &ReservedPorts,
    initial: bool,
) -> io::Result<Vec<Configuration>> {
    let ports = reserved.lock().unwrap();
    let mut staged = Vec::new();
    for service in services {
        if retiring.contains(&service.name) {
            return Err(io::Error::other(format!(
                "{}: previous service is still stopping",
                service.name
            )));
        }
        if let Some(port) = service.target
            && ports.active.get(&port).is_some_and(|owner| {
                owner != &service.name
                    && !(initial && owner == "<stale>")
                    && !(owner == "<stale>"
                        && supervisors
                            .get(&service.name)
                            .and_then(|sender| {
                                sender.borrow().as_ref().map(|old| old.service.target)
                            })
                            .flatten()
                            == Some(port))
            })
        {
            return Err(io::Error::other(format!(
                "{}: target {port} is reserved by an active generation",
                service.name
            )));
        }
        let current = supervisors
            .get(&service.name)
            .and_then(|sender| sender.borrow().clone());
        let listener = match current {
            Some(current) if current.service.listen == service.listen => current.listener,
            _ => {
                if let Some(port) = config::loopback_listener_port(service.listen)
                    && ports.active.contains_key(&port)
                {
                    return Err(io::Error::other(format!(
                        "{}: listener port {port} is reserved by an active generation",
                        service.name
                    )));
                }
                Arc::new(bind(&service)?)
            }
        };
        staged.push(Configuration {
            service: Arc::new(service),
            listener,
            dependencies: Vec::new(),
        });
    }
    Ok(staged)
}

fn bind(service: &config::Service) -> io::Result<TcpListener> {
    let bind = || {
        let socket = if service.listen.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        socket.set_reuseaddr(true)?;
        socket.bind(service.listen)?;
        socket.listen(1024)
    };
    bind().map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("{}: cannot bind {}: {error}", service.name, service.listen),
        )
    })
}

struct Support {
    runtime: Arc<runtime::Runtime>,
    blocked: HashMap<String, io::Error>,
    handles: HashMap<String, dependency::Dependency>,
    status_entries: Option<status::Registry>,
}

fn commit(
    candidate: Vec<Configuration>,
    supervisors: &mut Supervisors,
    retiring: &mut HashSet<String>,
    reserved: &ReservedPorts,
    tasks: &mut Tasks,
    support: &mut Support,
) {
    let Support {
        runtime,
        blocked,
        handles,
        status_entries,
    } = support;
    let status_entries = status_entries.as_ref();
    reserved.lock().unwrap().configured = candidate
        .iter()
        .flat_map(|configuration| {
            let service = &configuration.service;
            service
                .target
                .into_iter()
                .chain(config::loopback_listener_port(service.listen))
        })
        .collect();

    let mut previous = std::mem::take(supervisors);
    let mut mailboxes = HashMap::new();
    for configuration in &candidate {
        let name = &configuration.service.name;
        if !handles.contains_key(name) {
            let (handle, mailbox) = dependency::Requests::new(name.clone(), candidate.len());
            handles.insert(name.clone(), handle);
            mailboxes.insert(name.clone(), mailbox);
        }
    }
    for mut configuration in candidate {
        configuration.dependencies = configuration
            .service
            .depends_on
            .iter()
            .map(|name| handles[name].clone())
            .collect();
        let name = configuration.service.name.clone();
        let sender = if let Some(sender) = previous.remove(&name) {
            if sender
                .borrow()
                .as_ref()
                .is_some_and(|old| old.service != configuration.service)
            {
                sender.send_replace(Some(configuration));
            }
            sender
        } else {
            let (sender, receiver) = watch::channel(Some(configuration.clone()));
            let supervisor = Supervisor::new(
                configuration,
                receiver,
                reserved.clone(),
                runtime.clone(),
                blocked
                    .get(&name)
                    .map(|error| io::Error::other(error.to_string())),
                mailboxes.remove(&name).unwrap(),
                status_entries.map(|entries| {
                    entries
                        .lock()
                        .unwrap()
                        .entry(name.clone())
                        .or_insert_with(|| status::Status::new(name.clone()))
                        .clone()
                }),
            );
            let task_name = name.clone();
            tasks.spawn(async move { (task_name, supervisor.run().await) });
            sender
        };
        supervisors.insert(name, sender);
    }
    for (name, sender) in previous {
        handles.remove(&name);
        if let Some(entries) = status_entries {
            entries.lock().unwrap().remove(&name);
        }
        retiring.insert(name);
        sender.send_replace(None);
    }
}
