use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{FetchError, QueryOptions, ReadPolicy};

use crate::common::client;
use crate::{counting_fetcher, wait_for};

/// SWR end-to-end — stale read returns the old value immediately, the
/// background refresh lands, and a subscriber observes the new value.
#[tokio::test(start_paused = true)]
async fn swr_end_to_end() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));

    let first = client
        .fetch(
            "k",
            counting_fetcher(&calls),
            ReadPolicy::StaleWhileRevalidate,
        )
        .await
        .expect("first load");
    assert_eq!(*first, 1);

    tokio::time::sleep(Duration::from_secs(3)).await; // past the 2s stale_time

    let stale = client
        .fetch(
            "k",
            counting_fetcher(&calls),
            ReadPolicy::StaleWhileRevalidate,
        )
        .await
        .expect("stale hit returns immediately");
    assert_eq!(*stale, 1, "old value served while revalidating");

    let mut handle = client.subscribe::<_, u32, String, _>(
        "k",
        counting_fetcher(&calls),
        QueryOptions::default(),
    );
    wait_for(&mut handle, 2).await;
    let refreshed = handle.snapshot();
    assert!(!refreshed.is_validating, "refresh settled");
    assert!(refreshed.error.is_none());
}

/// The fetch task is detached from its caller — a timed-out `fetch()`
/// still commits to the cache.
#[tokio::test(start_paused = true)]
async fn detached_fetch_commits_after_caller_timeout() {
    let client = client();
    let fetcher = |_key: &'static str| async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok::<u32, String>(7)
    };

    let timed_out = tokio::time::timeout(
        Duration::from_secs(1),
        client.fetch("k", fetcher, ReadPolicy::EnsureFresh),
    )
    .await;
    assert!(
        timed_out.is_err(),
        "caller gave up (timeouts belong to the caller)"
    );

    tokio::time::sleep(Duration::from_secs(10)).await;

    let cached = client
        .fetch("k", fetcher, ReadPolicy::CacheOnly)
        .await
        .expect("detached fetch committed");
    assert_eq!(*cached, 7);
}

/// Identical segments under different value types are distinct
/// entries; typed reads downcast safely on both.
#[tokio::test(start_paused = true)]
async fn same_segments_different_types_are_distinct_entries() {
    let client = client();
    client.set::<_, u32, String>("k", 7);
    client.set::<_, String, String>("k", "seven".to_string());

    let number = client
        .fetch(
            "k",
            |_key: &'static str| std::future::ready(Ok::<u32, String>(0)),
            ReadPolicy::CacheOnly,
        )
        .await
        .expect("u32 entry");
    assert_eq!(*number, 7);

    let text = client
        .fetch(
            "k",
            |_key: &'static str| std::future::ready(Ok::<String, String>(String::new())),
            ReadPolicy::CacheOnly,
        )
        .await
        .expect("string entry");
    assert_eq!(text.as_str(), "seven");
}

/// A `CacheOnly` read of an unknown key misses without creating an entry.
#[tokio::test(start_paused = true)]
async fn cache_only_miss() {
    let client = client();
    let miss = client
        .fetch(
            "unknown",
            |_key: &'static str| std::future::ready(Ok::<u32, String>(0)),
            ReadPolicy::CacheOnly,
        )
        .await;
    assert!(matches!(miss, Err(FetchError::Miss)));
}

/// `EnsureFresh` waits out staleness: a stale entry is refetched before returning.
#[tokio::test(start_paused = true)]
async fn ensure_fresh_refetches_stale_data() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));

    let first = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("first load");
    assert_eq!(*first, 1);

    tokio::time::sleep(Duration::from_secs(3)).await;

    let fresh = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("refetched");
    assert_eq!(*fresh, 2, "EnsureFresh never returns stale data");
}

/// An equal commit must still wake `EnsureFresh` waiters —
/// structural sharing keeps the Arc but never suppresses the notify.
#[tokio::test(start_paused = true)]
async fn equal_commit_still_wakes_ensure_fresh_waiters() {
    let client = client();
    let constant = |_key: &'static str| std::future::ready(Ok::<u32, String>(42));

    let first = client
        .fetch_eq("k", constant, ReadPolicy::EnsureFresh)
        .await
        .expect("first load");

    tokio::time::sleep(Duration::from_secs(3)).await; // past stale_time

    // The stale EnsureFresh read starts a new flight whose result is equal.
    // If the equal commit skipped its notify, this would hang until the
    // timeout below fires.
    let second = tokio::time::timeout(
        Duration::from_secs(30),
        client.fetch_eq("k", constant, ReadPolicy::EnsureFresh),
    )
    .await
    .expect("waiter woken by the equal commit")
    .expect("refresh succeeds");

    assert!(
        Arc::ptr_eq(&first, &second),
        "structural sharing kept the Arc across the refresh"
    );
}

/// Dependent queries — a fetcher fetches another key through a
/// weak client; the shared index is deduplicated across dependents, and the
/// weak capture leaves no reference cycle behind.
#[tokio::test(start_paused = true)]
async fn dependent_queries_fetch_through_a_weak_client() {
    let client = client();
    let index_calls = Arc::new(AtomicU32::new(0));
    let weak = client.downgrade();

    let item_fetcher = {
        let index_calls = Arc::clone(&index_calls);
        let weak = weak.clone();
        move |(_, id): (&'static str, u64)| {
            let weak = weak.clone();
            let index_calls = Arc::clone(&index_calls);
            async move {
                let client = weak.upgrade().ok_or_else(|| "client gone".to_string())?;
                let index = client
                    .fetch(
                        ("assets", "index"),
                        {
                            let index_calls = Arc::clone(&index_calls);
                            move |_key: (&'static str, &'static str)| {
                                let index_calls = Arc::clone(&index_calls);
                                async move {
                                    index_calls.fetch_add(1, Ordering::SeqCst);
                                    Ok::<Vec<u64>, String>(vec![10, 20, 30])
                                }
                            }
                        },
                        ReadPolicy::StaleWhileRevalidate,
                    )
                    .await
                    .map_err(|e| format!("index failed: {e}"))?;
                index
                    .iter()
                    .find(|item| **item == id)
                    .copied()
                    .ok_or_else(|| "missing".to_string())
            }
        }
    };

    let first = client
        .fetch(
            ("asset", 10u64),
            item_fetcher.clone(),
            ReadPolicy::EnsureFresh,
        )
        .await
        .expect("item 10");
    assert_eq!(*first, 10);
    let second = client
        .fetch(("asset", 20u64), item_fetcher, ReadPolicy::EnsureFresh)
        .await
        .expect("item 20");
    assert_eq!(*second, 20);
    assert_eq!(
        index_calls.load(Ordering::SeqCst),
        1,
        "the index is fetched once and shared across dependents"
    );

    // The weak capture forms no cycle: dropping the last strong client frees
    // the cache even though entries still store the dependent fetcher.
    drop(client);
    assert!(
        weak.upgrade().is_none(),
        "cache freed; no fetcher-held cycle"
    );
}
