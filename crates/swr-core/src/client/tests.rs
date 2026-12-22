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

#[tokio::test]
async fn a_late_notification_cannot_undo_or_restart_a_newer_write() {
    for interrupted in [false, true] {
        delay_settlement(interrupted).await;
    }
}

async fn delay_settlement(interrupted: bool) {
    use crate::machine::{Commit, Effect, Interrupted};
    use std::sync::Barrier;
    let client = SwrClient::new(Arc::new(ManualGc));
    let handle = client.observe::<_, u32, String>("k", QueryOptions::immutable());
    let shared = &client.shared;
    let mut read = shared.inner.lock().handle(
        Read {
            query: Registration {
                key: QueryKey::new::<u32, String>("k"),
                fetcher: Some(Arc::new(|| Box::pin(std::future::pending()))),
                compare: None,
                opts: QueryOptions::immutable(),
            },
            policy: ReadPolicy::EnsureFresh,
        },
        shared.runtime.now(),
    );
    let ReadOutcome::Wait {
        entry, target, rx, ..
    } = read.outcome
    else {
        panic!("expected a waiter")
    };
    let seen = rx.borrow().version;
    let Effect::StartFetch { flight, .. } = read.effects.remove(0) else {
        panic!("expected a flight")
    };
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let now = shared.runtime.now();
            let settlement = if interrupted {
                shared.inner.lock().handle(Interrupted(flight), now)
            } else {
                shared.inner.lock().handle(
                    Commit {
                        flight: &flight,
                        result: Ok(Arc::new(1u32)),
                        equal: None,
                    },
                    now,
                )
            };
            barrier.wait();
            barrier.wait();
            shared.publish(settlement);
        });
        barrier.wait();
        shared.dispatch(Event::WaitPoke(entry.clone(), seen));
        let restarted = client.peek::<_, u32, String>("k").unwrap().is_validating;
        client.set::<_, u32, String>("k", 2);
        barrier.wait();
        assert!(!restarted, "the result was applied but not published yet");
    });
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&2)
    );
    assert_eq!(handle.snapshot().data.as_deref(), Some(&2));
    let outcome = tokio::time::timeout(Duration::from_secs(1), client.wait(rx, target, &entry))
        .await
        .unwrap();
    assert!(matches!(outcome, WaitOutcome::Data(data) if data.downcast_ref::<u32>() == Some(&2)));
}

#[tokio::test(start_paused = true)]
async fn dropping_an_unpolled_task_only_interrupts_its_own_flight() {
    struct Queue(mpsc::UnboundedSender<RuntimeFuture>);
    impl Runtime for Queue {
        fn now(&self) -> Instant {
            ManualGc.now()
        }
        fn spawn(&self, task: RuntimeFuture) {
            assert!(self.0.send(task).is_ok());
        }
        fn sleep_until(&self, at: Instant) -> RuntimeFuture {
            ManualGc.sleep_until(at)
        }
    }
    let (tx, mut tasks) = mpsc::unbounded_channel();
    let client = SwrClient::new(Arc::new(Queue(tx)));
    let loader = |_: &'static str| async { Ok::<u32, String>(7) };
    let handle = client.subscribe("k", loader, QueryOptions::default());
    let old = tasks.try_recv().unwrap();
    client.invalidate("k");
    let current = tasks.try_recv().unwrap();
    drop(old);
    assert!(handle.snapshot().is_validating);

    let read = || client.fetch("k", loader, ReadPolicy::EnsureFresh);
    let (mut a, mut b) = (std::pin::pin!(read()), std::pin::pin!(read()));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(a.as_mut().poll(&mut cx).is_pending());
    assert!(b.as_mut().poll(&mut cx).is_pending());
    drop(current);
    for mut reader in [a, b] {
        assert!(matches!(
            reader.as_mut().poll(&mut cx),
            std::task::Poll::Ready(Err(FetchError::Interrupted))
        ));
    }
    assert!(!handle.snapshot().is_validating);
    assert!(handle.snapshot().error.is_none());
    assert!(tasks.is_empty(), "no implicit retry on a stopped executor");
    assert_eq!(handle.revalidate(), RevalidateOutcome::Started);
    tasks.try_recv().unwrap().await;
    assert_eq!(handle.snapshot().data.as_deref(), Some(&7));
}
