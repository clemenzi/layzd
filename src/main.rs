mod config;
mod ipc;
mod process;
mod proxy;
mod service;

use process::ReservedPorts;
use service::{Configuration, Supervisor};
use std::{
    collections::{BTreeMap, HashSet},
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
    let reserved = ReservedPorts::default();
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut supervisors = Supervisors::new();
    let mut retiring = HashSet::new();
    let mut tasks = Tasks::new();

    let initial = stage(config::load(&path)?, &supervisors, &retiring, &reserved)?;
    commit(
        initial,
        &mut supervisors,
        &mut retiring,
        &reserved,
        &mut tasks,
    );
    eprintln!("lazyd: ready ({} TCP listeners)", supervisors.len());
    let mut result = Ok(());
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            _ = hangup.recv() => {
                match config::load(&path).and_then(|services| stage(services, &supervisors, &retiring, &reserved)) {
                    Ok(candidate) => {
                        commit(candidate, &mut supervisors, &mut retiring, &reserved, &mut tasks);
                        eprintln!("lazyd: configuration reloaded ({} TCP listeners)", supervisors.len());
                    }
                    Err(error) => eprintln!("lazyd: configuration reload failed: {error}"),
                }
            }
            Some(completed) = tasks.join_next() => {
                match completed {
                    Ok((name, Ok(()))) if retiring.remove(&name) => continue,
                    Ok((_, Err(error))) => result = Err(error),
                    Err(error) => result = Err(io::Error::other(error)),
                    Ok(_) => result = Err(io::Error::other("supervisor exited unexpectedly")),
                }
                break;
            }
        }
    }
    eprintln!("lazyd: shutting down");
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
            && ports
                .active
                .get(&port)
                .is_some_and(|owner| owner != &service.name)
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

fn commit(
    candidate: Vec<Configuration>,
    supervisors: &mut Supervisors,
    retiring: &mut HashSet<String>,
    reserved: &ReservedPorts,
    tasks: &mut Tasks,
) {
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
    for configuration in candidate {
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
            let supervisor = Supervisor::new(configuration, receiver, reserved.clone());
            let task_name = name.clone();
            tasks.spawn(async move { (task_name, supervisor.run().await) });
            sender
        };
        supervisors.insert(name, sender);
    }
    for (name, sender) in previous {
        retiring.insert(name);
        sender.send_replace(None);
    }
}
