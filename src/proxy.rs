use crate::process::backend;
use std::time::Duration;
use tokio::{
    io::copy_bidirectional,
    net::TcpStream,
    time::{sleep, timeout},
};

pub async fn wait_ready(port: u16) {
    let mut delay = Duration::from_millis(10);
    loop {
        if TcpStream::connect(backend(port)).await.is_ok() {
            return;
        }
        sleep(delay).await;
        delay = (delay * 2).min(Duration::from_millis(250));
    }
}

// Detached services have no process exit to monitor.
pub async fn monitor(port: u16) {
    let mut failures = 0;
    while failures < 3 {
        sleep(Duration::from_secs(10)).await;
        match timeout(Duration::from_secs(2), TcpStream::connect(backend(port))).await {
            Ok(Ok(_)) => failures = 0,
            _ => failures += 1,
        }
    }
}

pub async fn relay(mut client: TcpStream, port: u16, connect_timeout: Duration) {
    if let Ok(Ok(mut target)) = timeout(connect_timeout, TcpStream::connect(backend(port))).await {
        // Disconnects and resets are normal outcomes on either side.
        let _ = copy_bidirectional(&mut client, &mut target).await;
    }
}
