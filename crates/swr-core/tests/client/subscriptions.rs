use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{FetchError, QueryHandle, QueryOptions, ReadPolicy, SwrClient};

use crate::common::{TestRuntime, client};
use crate::{counting_fetcher, wait_for};

/// Dropping the last handle starts the GC countdown; reads keep the entry
/// alive; expiry removes it.
#[tokio::test(start_paused = true)]
async fn gc_collects_after_unsubscribe() {
    let client = SwrClient::builder()
        .default_options(QueryOptions {
            gc_time: Duration::from_secs(5),
            ..QueryOptions::default()
        })
        .build(Arc::new(TestRuntime));
    let calls = Arc::new(AtomicU32::new(0));

    let mut handle = client.subscribe::<_, u32, String, _>(
        "k",
        counting_fetcher(&calls),
        QueryOptions {
            gc_time: Duration::from_secs(5),
            ..QueryOptions::default()
        },
    );
    wait_for(&mut handle, 1).await;
    drop(handle);

    tokio::time::sleep(Duration::from_secs(1)).await;
    let cached = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::CacheOnly)
        .await
        .expect("still cached before gc_time");
    assert_eq!(*cached, 1);

    tokio::time::sleep(Duration::from_secs(6)).await;
    let miss = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::CacheOnly)
        .await;
    assert!(
        matches!(miss, Err(FetchError::Miss)),
        "entry collected after gc_time"
    );
}

/// Refresh ticks at the min subscriber interval and stops once the last
/// subscriber leaves.
#[tokio::test(start_paused = true)]
async fn refresh_ticks_while_subscribed() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));

    let mut handle = client.subscribe::<_, u32, String, _>(
        "k",
        counting_fetcher(&calls),
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..QueryOptions::default()
        },
    );
    wait_for(&mut handle, 1).await;

    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "initial load plus refreshes at t+5 and t+10"
    );

    drop(handle);
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "refresh stops with no subscribers"
    );
}

/// `subscribe_eq` exposes the stable Arc through snapshots, giving
/// subscribers an O(1) no-change check.
#[tokio::test(start_paused = true)]
async fn subscribe_eq_stabilizes_snapshot_arcs() {
    let client = client();
    let constant = |_key: &'static str| std::future::ready(Ok::<u32, String>(7));
    let mut handle = client.subscribe_eq::<_, u32, String, _>(
        "k",
        constant,
        QueryOptions {
            stale_time: Duration::ZERO,
            ..QueryOptions::default()
        },
    );
    wait_for(&mut handle, 7).await;
    let first = handle.snapshot().data.expect("loaded");

    handle.revalidate();
    loop {
        let state = handle.snapshot();
        if !state.is_validating {
            let second = state.data.expect("still loaded");
            assert!(Arc::ptr_eq(&first, &second), "equal refresh kept the Arc");
            break;
        }
        handle.changed().await.expect("channel open");
    }
}

/// `observe()` watches `set()`-fed keys end to end.
#[tokio::test(start_paused = true)]
async fn observe_watches_local_writes() {
    let client = client();
    client.set::<_, u32, String>("k", 1);

    let mut handle = client.observe::<_, u32, String>("k", QueryOptions::default());
    assert_eq!(handle.snapshot().data.as_deref(), Some(&1));

    // Revalidation is inert without a fetcher — and must not wedge anything.
    handle.revalidate();

    client.set::<_, u32, String>("k", 2);
    wait_for(&mut handle, 2).await;
    assert!(!handle.snapshot().is_validating);
}

/// Multi-key observation needs no core combinator — boxed `changed()`
/// futures multiplex in one task, and their cancel safety means re-creating
/// them each round loses no notifications.
#[tokio::test(start_paused = true)]
async fn multiplexing_changed_futures_in_one_task() {
    use std::task::Poll;

    let client = client();
    for i in 0..3u32 {
        client.set::<_, u32, String>(("dev", i), 0);
    }
    let mut handles: Vec<QueryHandle<u32, String>> = (0..3u32)
        .map(|i| client.observe(("dev", i), QueryOptions::default()))
        .collect();

    tokio::spawn({
        let client = client.clone();
        async move {
            for i in 0..3u32 {
                tokio::time::sleep(Duration::from_millis(10)).await;
                client.set::<_, u32, String>(("dev", i), i + 1);
            }
        }
    });

    let mut seen = [0u32; 3];
    while seen.contains(&0) {
        {
            // Hand-rolled select-any over boxed changed() futures; the
            // borrows end with this block, before the snapshots below.
            let mut races: Vec<_> = handles.iter_mut().map(|h| Box::pin(h.changed())).collect();
            std::future::poll_fn(|cx| {
                for race in &mut races {
                    if let Poll::Ready(result) = race.as_mut().poll(cx) {
                        return Poll::Ready(result);
                    }
                }
                Poll::Pending
            })
            .await
            .expect("channels open");
        }
        for (i, handle) in handles.iter().enumerate() {
            if let Some(value) = handle.snapshot().data.as_deref() {
                seen[i] = *value;
            }
        }
    }
    assert_eq!(seen, [1, 2, 3]);
}

/// A runtime may finish a ready loader inside `spawn`. Its commit then publishes
/// before the older notification that announced the start of the same flight.
#[tokio::test(start_paused = true)]
async fn inline_completion_cannot_be_overwritten_by_start_notification() {
    use std::task::{Context, Waker};

    use swr_core::{CancellationPolicy, Instant, Runtime, RuntimeFuture};

    struct Eager;

    impl Runtime for Eager {
        fn now(&self) -> Instant {
            TestRuntime.now()
        }

        fn spawn(&self, mut future: RuntimeFuture) {
            let mut cx = Context::from_waker(Waker::noop());
            if future.as_mut().poll(&mut cx).is_pending() {
                TestRuntime.spawn(future);
            }
        }

        fn sleep_until(&self, at: Instant) -> RuntimeFuture {
            TestRuntime.sleep_until(at)
        }
    }

    for policy in [
        CancellationPolicy::KeepRunning,
        CancellationPolicy::CancelWhenUnused,
    ] {
        let client = SwrClient::builder()
            .cancellation_policy(policy)
            .build(Arc::new(Eager));
        let calls = Arc::new(AtomicU32::new(0));
        let mut handle = client.subscribe("k", counting_fetcher(&calls), QueryOptions::default());
        assert_eq!(handle.snapshot().data.as_deref(), Some(&1));
        assert!(!handle.snapshot().is_validating);
        handle.revalidate();
        handle.changed().await.expect("refresh published");
        assert_eq!(handle.snapshot().data.as_deref(), Some(&2));
        assert!(!handle.snapshot().is_validating);
    }
}
