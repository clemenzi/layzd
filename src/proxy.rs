use crate::{
    config::Service,
    process::{self, Group, backend},
};
use std::{io, path::Path, time::Duration};
use tokio::{
    io::copy_bidirectional,
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};

pub async fn wait_ready(port: u16, deadline: Instant) -> io::Result<()> {
    timeout_at(deadline, async {
        let mut delay = Duration::from_millis(10);
        loop {
            if TcpStream::connect(backend(port)).await.is_ok() {
                return;
            }
            sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(250));
        }
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "backend readiness deadline expired",
        )
    })
}

async fn probe(
    service: &Service,
    port: u16,
    ipc: &Path,
    helper: &mut Option<Group>,
    deadline: Instant,
) -> io::Result<()> {
    let now = Instant::now();
    if now >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "health check deadline expired",
        ));
    }
    let deadline = deadline.min(now + service.healthcheck_timeout);
    if let Some(args) = &service.healthcheck {
        process::execute(helper, service, args, port, ipc, deadline).await
    } else {
        timeout_at(deadline, TcpStream::connect(backend(port))).await??;
        Ok(())
    }
}

pub async fn ready(
    service: &Service,
    port: u16,
    ipc: &Path,
    helper: &mut Option<Group>,
    deadline: Instant,
) -> io::Result<()> {
    loop {
        wait_ready(port, deadline).await?;
        if service.healthcheck.is_none() {
            return Ok(());
        }
        let result = probe(service, port, ipc, helper, deadline).await;
        if result.is_ok() || helper.is_some() {
            return result;
        }
        timeout_at(deadline, sleep(Duration::from_millis(250))).await?;
    }
}

pub async fn monitor(
    service: &Service,
    port: u16,
    ipc: &Path,
    helper: &mut Option<Group>,
) -> io::Result<()> {
    let mut failures = 0;
    loop {
        sleep(service.healthcheck_interval).await;
        let deadline = Instant::now() + service.healthcheck_timeout;
        match probe(service, port, ipc, helper, deadline).await {
            Ok(()) => failures = 0,
            Err(error) => {
                failures += 1;
                eprintln!(
                    "{}: health check failed ({failures}/{}): {error}",
                    service.name, service.healthcheck_retries
                );
                if helper.is_some() || failures >= service.healthcheck_retries {
                    return Err(io::Error::other("backend unhealthy"));
                }
            }
        }
    }
}

pub async fn relay(mut client: TcpStream, port: u16, connect_timeout: Duration) {
    if let Ok(Ok(mut target)) = timeout(connect_timeout, TcpStream::connect(backend(port))).await {
        // Disconnects and resets are normal outcomes on either side.
        let _ = copy_bidirectional(&mut client, &mut target).await;
    }
}
