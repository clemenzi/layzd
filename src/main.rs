mod config;
mod dependency;
mod ipc;
mod process;
mod proxy;
mod service;

use service::Supervisor;
use std::{
    collections::{HashMap, HashSet},
    io,
    process::ExitCode,
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if let Err(error) = run().await {
        eprintln!("lazyd: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> io::Result<()> {
    let services = config::load()?;
    let reserved = Arc::new(Mutex::new(
        services
            .iter()
            .flat_map(|service| {
                service
                    .target
                    .into_iter()
                    .chain(config::loopback_listener_port(service.listen))
            })
            .collect::<HashSet<_>>(),
    ));

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut listeners = Vec::new();
    for service in services {
        let listener = TcpListener::bind(service.listen).await.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("{}: cannot bind {}: {error}", service.name, service.listen),
            )
        })?;
        listeners.push((service, listener));
    }

    let (shutdown, receiver) = watch::channel(());
    let mut tasks = JoinSet::new();
    let mut handles = HashMap::new();
    let mut requests = HashMap::new();
    for (service, _) in &listeners {
        let (handle, mailbox) = dependency::Requests::new(service.name.clone(), listeners.len());
        handles.insert(service.name.clone(), handle);
        requests.insert(service.name.clone(), mailbox);
    }
    for (service, listener) in listeners {
        let dependencies = service
            .depends_on
            .iter()
            .map(|name| handles[name].clone())
            .collect();
        let mailbox = requests.remove(&service.name).unwrap();
        tasks.spawn(
            Supervisor::new(
                service,
                listener,
                receiver.clone(),
                reserved.clone(),
                dependencies,
                mailbox,
            )
            .run(),
        );
    }
    drop(handles);
    eprintln!("lazyd: ready ({} TCP listeners)", tasks.len());
    let mut result = Ok(());
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
        Some(completed) = tasks.join_next() => {
            result = completed.map_err(io::Error::other).and_then(|result| result);
        }
    }
    eprintln!("lazyd: shutting down");
    shutdown.send_replace(());
    while let Some(completed) = tasks.join_next().await {
        if let Err(error) = completed
            .map_err(io::Error::other)
            .and_then(|result| result)
        {
            result = Err(error);
        }
    }
    result
}
