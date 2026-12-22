use std::sync::Arc;
use std::time::Duration;

use swr_core::{CacheStats, CancellationPolicy, QueryOptions, ReadPolicy, SwrClient};

use crate::common::TestRuntime;

#[tokio::test(start_paused = true)]
async fn idle_capacity_tracks_real_access_even_for_infinite_lifetimes() {
    let client = SwrClient::builder()
        .max_idle_entries(2)
        .default_options(QueryOptions {
            gc_time: Duration::MAX,
            ..QueryOptions::default()
        })
        .build(Arc::new(TestRuntime));
    let clone = client.clone();
    assert_eq!(clone.stats(), CacheStats::default());
    for k in ["a", "b"] {
        client.set::<_, u32, ()>(k, 1);
    }
    // All operations run at the same clock instant. Only a real hit moves a.
    let hit = client
        .fetch("a", |_| async { Err::<u32, ()>(()) }, ReadPolicy::CacheOnly)
        .await
        .unwrap();
    assert!(client.peek::<_, u32, ()>("b").is_some());
    client.invalidate("b");
    client.set::<_, u32, ()>("c", 3);
    assert!(client.peek::<_, u32, ()>("b").is_none());
    assert!(client.peek::<_, u32, ()>("a").is_some());
    let pinned = clone.observe::<_, u32, ()>("a", client.default_options().clone());
    client.set::<_, u32, ()>("d", 4);
    let stats = clone.stats();
    assert_eq!(
        (stats.entries, stats.idle_entries, stats.subscribers),
        (3, 2, 1)
    );
    drop(pinned);
    assert!(client.peek::<_, u32, ()>("c").is_none());
    assert_eq!(*hit, 1);
    let stats = client.stats();
    assert_eq!((stats.evictions, stats.expirations), (2, 0));
    assert_eq!(
        (stats.entries, stats.idle_entries, stats.subscribers),
        (2, 2, 0)
    );
    assert_eq!(stats, clone.stats());
}

#[tokio::test(start_paused = true)]
async fn zero_capacity_does_not_lose_a_shared_commit_or_failure() {
    for policy in [
        CancellationPolicy::KeepRunning,
        CancellationPolicy::CancelWhenUnused,
    ] {
        let client = SwrClient::builder()
            .max_idle_entries(0)
            .cancellation_policy(policy)
            .build(Arc::new(TestRuntime));
        let fetch = || {
            client.fetch(
                "value",
                |_| async { Ok::<_, ()>(7_u32) },
                ReadPolicy::EnsureFresh,
            )
        };
        let (a, b) = tokio::join!(fetch(), fetch());
        assert!(Arc::ptr_eq(&a.unwrap(), &b.unwrap()));
        let stats = client.stats();
        assert_eq!(
            (stats.entries, stats.inflight, stats.idle_entries),
            (0, 0, 0)
        );
        assert_eq!((stats.deduplicated, stats.evictions), (1, 1));
        let err = client
            .fetch(
                "value",
                |_| async { Err::<u32, ()>(()) },
                ReadPolicy::EnsureFresh,
            )
            .await;
        assert!(matches!(err, Err(swr_core::FetchError::Fetch(_))));
        assert_eq!(client.stats().evictions, 2);
        assert_eq!(client.stats().entries, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn stats_distinguish_live_requests_from_cancellation_and_gc() {
    let client = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(TestRuntime));
    let subscribe = || {
        client.subscribe(
            "busy",
            |_| std::future::pending::<Result<u32, ()>>(),
            QueryOptions::default(),
        )
    };
    let a = subscribe();
    let b = subscribe();
    let stats = client.stats();
    assert_eq!(
        (stats.subscribers, stats.inflight, stats.deduplicated),
        (2, 1, 1)
    );
    drop(a);
    assert_eq!(client.stats().inflight, 1);
    drop(b);
    assert_eq!(client.stats().inflight, 0);
    assert_eq!(client.stats().idle_entries, 1);
    tokio::time::sleep(Duration::from_secs(301)).await;
    let stats = client.stats();
    assert_eq!(
        (stats.entries, stats.subscribers, stats.inflight),
        (0, 0, 0)
    );
    assert_eq!(
        (stats.expirations, stats.evictions, stats.deduplicated),
        (1, 0, 1)
    );
}
