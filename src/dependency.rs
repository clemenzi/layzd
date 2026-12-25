//! Internal demand and generation-scoped leases between service supervisors.
use std::{future::pending, io, sync::Arc};
use tokio::sync::{Notify, mpsc, oneshot, watch};

type Lease = watch::Receiver<()>;
type Request = oneshot::Sender<Lease>;

#[derive(Clone)]
pub struct Dependency {
    pub name: String,
    sender: mpsc::Sender<Request>,
    cancelled: Arc<Notify>,
}

impl Dependency {
    pub async fn acquire(&self) -> io::Result<Lease> {
        let cancelled = CancelOnDrop(&self.cancelled);
        let (reply, receiver) = oneshot::channel();
        let unavailable = || io::Error::other(format!("dependency {} unavailable", self.name));
        self.sender.send(reply).await.map_err(|_| unavailable())?;
        let lease = receiver.await.map_err(|_| unavailable())?;
        drop(cancelled);
        if lease.has_changed().unwrap_or(true) {
            return Err(unavailable());
        }
        Ok(lease)
    }
}

struct CancelOnDrop<'a>(&'a Notify);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

pub struct Requests {
    pub cancelled: Arc<Notify>,
    receiver: mpsc::Receiver<Request>,
    waiting: Vec<Request>,
}

impl Requests {
    pub fn new(name: String, capacity: usize) -> (Dependency, Self) {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        let cancelled = Arc::new(Notify::new());
        (
            Dependency {
                name,
                sender,
                cancelled: cancelled.clone(),
            },
            Self {
                cancelled,
                receiver,
                waiting: Vec::new(),
            },
        )
    }

    pub async fn next(&mut self) -> Request {
        match self.receiver.recv().await {
            Some(request) => request,
            None => pending().await,
        }
    }

    pub fn queue(&mut self, request: Request) {
        self.prune();
        if !request.is_closed() {
            self.waiting.push(request);
        }
    }

    pub fn prune(&mut self) {
        self.waiting.retain(|request| !request.is_closed());
        while let Ok(request) = self.receiver.try_recv() {
            if !request.is_closed() {
                self.waiting.push(request);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub fn ready(&mut self, generation: &watch::Sender<()>) {
        self.prune();
        for request in self.waiting.drain(..) {
            let _ = request.send(generation.subscribe());
        }
    }

    pub fn reject(&mut self) {
        self.waiting.clear();
        while self.receiver.try_recv().is_ok() {}
    }
}
