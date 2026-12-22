//! Bounded lifecycle contracts on real Tokio executors.

use std::future::{Future, pending, ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
use std::time::Duration;

use swr_core::{
    CancellationPolicy, FetchError, QueryHandle, QueryOptions, ReadPolicy, Runtime, SwrClient,
};
use swr_runtime_tokio::TokioRuntime;
use tokio::sync::oneshot;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(2);

fn executor() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
}

async fn settled(handle: &mut QueryHandle<u32, ()>) {
    timeout(LIMIT, async {
        while handle.snapshot().is_validating {
            handle.changed().await.unwrap();
        }
    })
    .await
    .expect("flight did not retire");
}

struct Dropped(Option<oneshot::Sender<()>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn paused_clock_is_bound_to_the_captured_handle_across_threads() {
    let runtime = TokioRuntime::current();
    let before = runtime.now();
    tokio::time::advance(Duration::from_secs(60)).await;
    let expected = runtime.now();
    assert_eq!(expected.duration_since(before), Duration::from_secs(60));
    let outside = std::thread::spawn(move || {
        assert_eq!(runtime.now(), expected);
        // A different entered runtime must not override the captured clock.
        let other = executor();
        let _guard = other.enter();
        runtime.now()
    })
    .join()
    .unwrap();
    assert_eq!(outside, expected);
}

#[test]
fn shutdown_before_first_poll_preserves_cached_data_and_releases_readers() {
    let runtime = executor();
    let client = SwrClient::new(Arc::new(TokioRuntime::from(runtime.handle().clone())));
    client.set::<_, u32, ()>("queued", 7);
    let updated = client.peek::<_, u32, ()>("queued").unwrap().updated_at;
    client.invalidate("queued");
    let loader = |_: &'static str| ready(Ok::<u32, ()>(8));
    let mut handle = client.subscribe("queued", loader, QueryOptions::default());
    let mut read = Box::pin(client.fetch("queued", loader, ReadPolicy::EnsureFresh));
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(handle.snapshot().is_validating);
    // No block_on: this current-thread executor never polled the task.
    drop(runtime);
    executor().block_on(async {
        assert!(matches!(
            timeout(LIMIT, read).await.unwrap(),
            Err(FetchError::Interrupted)
        ));
        settled(&mut handle).await;
        let state = handle.snapshot();
        assert_eq!(state.data.as_deref(), Some(&7));
        assert_eq!(state.updated_at, updated);
        assert!(state.error.is_none());
    });
}

#[test]
fn shutdown_retires_pending_flight_and_bounds_reads() {
    let runtime = executor();
    let client = SwrClient::new(Arc::new(TokioRuntime::from(runtime.handle().clone())));
    let (started_tx, started_rx) = oneshot::channel();
    let started_tx = Arc::new(Mutex::new(Some(started_tx)));
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
    let loader = move |_| {
        let guard = Dropped(dropped_tx.lock().unwrap().take());
        let started = started_tx.lock().unwrap().take();
        async move {
            let _guard = guard;
            if let Some(started) = started {
                let _ = started.send(());
            }
            pending::<Result<u32, ()>>().await
        }
    };
    let mut handle = runtime.block_on(async {
        let handle = client.subscribe("shutdown", loader, QueryOptions::default());
        timeout(LIMIT, started_rx).await.unwrap().unwrap();
        handle
    });
    let read_client = client.clone();
    let mut read = Box::pin(async move {
        read_client
            .fetch(
                "shutdown",
                |_| pending::<Result<u32, ()>>(),
                ReadPolicy::EnsureFresh,
            )
            .await
    });
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(runtime);
    let checker = executor();
    checker.block_on(async {
        timeout(LIMIT, dropped_rx).await.unwrap().unwrap();
        settled(&mut handle).await;
        assert!(!handle.snapshot().is_validating);
        assert!(matches!(
            timeout(LIMIT, read).await.unwrap(),
            Err(FetchError::Interrupted)
        ));
        // A dead executor is not required to recover, but a new read cannot hang.
        let result = timeout(
            LIMIT,
            client.fetch(
                "shutdown",
                |_| ready(Ok::<u32, ()>(9)),
                ReadPolicy::EnsureFresh,
            ),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(FetchError::Interrupted)));
        settled(&mut handle).await;
    });
}

#[tokio::test]
async fn last_external_unsubscribe_cancels_and_resubscription_recovers() {
    let client = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(TokioRuntime::current()));
    let (started_tx, started_rx) = oneshot::channel();
    let started_tx = Arc::new(Mutex::new(Some(started_tx)));
    let (dropped_tx, mut dropped_rx) = oneshot::channel();
    let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
    let loader = move |_| {
        let guard = Dropped(dropped_tx.lock().unwrap().take());
        let started = started_tx.lock().unwrap().take();
        async move {
            let _guard = guard;
            if let Some(started) = started {
                let _ = started.send(());
            }
            pending::<Result<u32, ()>>().await
        }
    };
    let first = client.subscribe("cancel", loader.clone(), QueryOptions::default());
    let second = client.subscribe("cancel", loader, QueryOptions::default());
    timeout(LIMIT, started_rx).await.unwrap().unwrap();
    std::thread::spawn(move || drop(first)).join().unwrap();
    assert!(client.peek::<_, u32, ()>("cancel").unwrap().is_validating);
    assert!(matches!(
        dropped_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    std::thread::spawn(move || drop(second)).join().unwrap();
    timeout(LIMIT, dropped_rx).await.unwrap().unwrap();
    assert!(!client.peek::<_, u32, ()>("cancel").unwrap().is_validating);
    let mut recovered = client.subscribe(
        "cancel",
        |_| ready(Ok::<u32, ()>(42)),
        QueryOptions::default(),
    );
    settled(&mut recovered).await;
    assert_eq!(recovered.snapshot().data.as_deref(), Some(&42));
}

#[tokio::test]
async fn keep_running_survives_last_external_unsubscribe_and_commits() {
    let client = SwrClient::new(Arc::new(TokioRuntime::current()));
    let (started_tx, started_rx) = oneshot::channel();
    let started_tx = Arc::new(Mutex::new(Some(started_tx)));
    let (release_tx, release_rx) = oneshot::channel();
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    let (dropped_tx, mut dropped_rx) = oneshot::channel();
    let dropped_tx = Arc::new(Mutex::new(Some(dropped_tx)));
    let loader = move |_| {
        let guard = Dropped(dropped_tx.lock().unwrap().take());
        let started = started_tx.lock().unwrap().take();
        let release = release_rx.lock().unwrap().take().expect("duplicate flight");
        async move {
            let _guard = guard;
            let _ = started.unwrap().send(());
            Ok::<u32, ()>(release.await.unwrap())
        }
    };
    let handle = client.subscribe("keep", loader, QueryOptions::default());
    timeout(LIMIT, started_rx).await.unwrap().unwrap();
    std::thread::spawn(move || drop(handle)).join().unwrap();
    assert!(client.peek::<_, u32, ()>("keep").unwrap().is_validating);
    assert!(matches!(
        dropped_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release_tx.send(7).expect("KeepRunning canceled the loader");
    let mut view = client.observe("keep", QueryOptions::default());
    settled(&mut view).await;
    timeout(LIMIT, dropped_rx).await.unwrap().unwrap();
    assert_eq!(view.snapshot().data.as_deref(), Some(&7));
    assert!(view.snapshot().error.is_none());
}

#[tokio::test]
async fn loader_panic_retires_flight_and_resubscription_recovers() {
    let client = SwrClient::new(Arc::new(TokioRuntime::current()));
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    let mut handle = client.subscribe(
        "panic",
        move |_| {
            let release = release_rx.lock().unwrap().take().unwrap();
            async move {
                release.await.unwrap();
                panic!("intentional loader panic");
                #[allow(unreachable_code)]
                Ok::<u32, ()>(0)
            }
        },
        QueryOptions::default(),
    );
    let mut read = Box::pin(client.fetch(
        "panic",
        |_| ready(Ok::<u32, ()>(0)),
        ReadPolicy::EnsureFresh,
    ));
    assert!(
        Pin::new(&mut read)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    release_tx.send(()).unwrap();
    assert!(matches!(
        timeout(LIMIT, read).await.unwrap(),
        Err(FetchError::Interrupted)
    ));
    settled(&mut handle).await;
    drop(handle);
    let mut recovered = client.subscribe(
        "panic",
        |_| ready(Ok::<u32, ()>(99)),
        QueryOptions::default(),
    );
    settled(&mut recovered).await;
    assert_eq!(recovered.snapshot().data.as_deref(), Some(&99));
}
