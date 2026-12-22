use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use parking_lot::Mutex;
use swr_core::{SwrClient, WeakSwrClient};
use tokio::sync::oneshot;

mod model;

type ReadGate = oneshot::Receiver<Result<u32, String>>;

#[derive(Clone)]
pub(super) struct Loader {
    gates: Arc<Mutex<VecDeque<ReadGate>>>,
    started: Arc<AtomicU32>,
    dropped: Arc<AtomicU32>,
    client: WeakSwrClient,
}

impl Loader {
    pub(super) fn new(client: &SwrClient) -> Self {
        Self {
            gates: Arc::default(),
            started: Arc::default(),
            dropped: Arc::default(),
            client: client.downgrade(),
        }
    }

    pub(super) fn gate(&self) -> oneshot::Sender<Result<u32, String>> {
        let (tx, rx) = oneshot::channel();
        self.gates.lock().push_back(rx);
        tx
    }

    pub(super) fn load(&self) -> Load {
        self.started.fetch_add(1, Ordering::SeqCst);
        Load {
            gate: self.gates.lock().pop_front().expect("gate for each flight"),
            dropped: Arc::clone(&self.dropped),
            client: self.client.clone(),
        }
    }

    pub(super) fn fetcher(&self) -> impl Fn(&'static str) -> Load + use<> {
        let loader = self.clone();
        move |_| loader.load()
    }

    pub(super) fn starts(&self) -> u32 {
        self.started.load(Ordering::SeqCst)
    }

    pub(super) fn drops(&self) -> u32 {
        self.dropped.load(Ordering::SeqCst)
    }
}

pub(super) struct Load {
    gate: ReadGate,
    dropped: Arc<AtomicU32>,
    client: WeakSwrClient,
}

impl Future for Load {
    type Output = Result<u32, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.gate)
            .poll(cx)
            .map(|result| result.expect("gate not abandoned before cancellation"))
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        // Re-entering the cache proves the underlying destructor is outside
        // the state lock, including superseded-flight and late-drop paths.
        if let Some(client) = self.client.upgrade() {
            let _ = client.peek::<_, u32, String>("k");
        }
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) async fn pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "caller still waiting"
        );
        Poll::Ready(())
    })
    .await;
}

pub(super) async fn settle() {
    // No wall-clock sleeps or automatic paused-clock advancement: each task
    // gets enough turns to consume a signal and publish its final snapshot.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}
