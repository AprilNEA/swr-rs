//! Recovery when an entry disappears while a direct reader is parked.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::{Instant, RuntimeFuture};

// Only the test can trigger collection. Do not advance the clock to infer
// whether a waiter is registered: the loader signals each new flight instead.
struct ManualGc;

impl Runtime for ManualGc {
    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    fn spawn(&self, future: RuntimeFuture) {
        tokio::spawn(future);
    }

    fn sleep_until(&self, _: Instant) -> RuntimeFuture {
        Box::pin(std::future::pending())
    }
}

type Reader = tokio::task::JoinHandle<Result<Arc<u32>, FetchError<String>>>;
type Reply = oneshot::Sender<Result<u32, String>>;

async fn next_request(requests: &mut mpsc::UnboundedReceiver<Reply>) -> Reply {
    tokio::time::timeout(Duration::from_secs(1), requests.recv())
        .await
        .expect("reader started a flight")
        .expect("loader still registered")
}

fn remove_entry(client: &SwrClient) {
    let key = QueryKey::new::<u32, String>("k");
    let signal = client.shared.inner.lock().remove_entry_for_test(&key);
    drop(signal); // A cancellation wake must happen outside the cache lock.
}

fn start_read(client: &SwrClient) -> (Reader, mpsc::UnboundedReceiver<Reply>) {
    let (tx, requests) = mpsc::unbounded_channel();
    let client = client.clone();
    let task = tokio::spawn(async move {
        let loader = move |_| {
            let (reply, result) = oneshot::channel();
            tx.send(reply).expect("test is listening");
            async move { result.await.expect("test owns the reply") }
        };
        client.fetch("k", loader, ReadPolicy::EnsureFresh).await
    });
    (task, requests)
}

#[tokio::test(start_paused = true)]
async fn closed_channel_self_heals() {
    let client = SwrClient::new(Arc::new(ManualGc));
    let (reader, mut requests) = start_read(&client);
    let old = next_request(&mut requests).await;
    remove_entry(&client);
    let fresh = next_request(&mut requests).await;
    assert!(!old.is_closed(), "default flights stay detached");
    fresh.send(Ok(42)).unwrap();
    assert_eq!(*reader.await.unwrap().unwrap(), 42);
    assert!(requests.is_empty(), "one flight per entry incarnation");
    old.send(Ok(1)).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&42)
    );
}

#[tokio::test(start_paused = true)]
async fn waiter_registration_survives_gc_rebuild_and_late_drop() {
    let client = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(ManualGc));
    let (reader, mut requests) = start_read(&client);
    let mut old = next_request(&mut requests).await;
    remove_entry(&client);
    let mut fresh = next_request(&mut requests).await;
    tokio::time::timeout(Duration::from_secs(1), old.closed())
        .await
        .unwrap();
    assert!(old.send(Ok(1)).is_err());
    assert!(!fresh.is_closed(), "the rebuilt flight still has a waiter");
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), fresh.closed())
        .await
        .unwrap();
    let state = client.peek::<_, u32, String>("k").unwrap();
    assert!(!state.is_validating);
    assert!(state.error.is_none());
    assert!(fresh.send(Ok(2)).is_err());
    assert!(requests.is_empty(), "no extra flight after cancellation");
}
