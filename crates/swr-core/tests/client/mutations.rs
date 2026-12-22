use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{MutateOptions, ReadPolicy};

use crate::common::client;
use crate::counting_fetcher;

/// An `EnsureFresh` waiter survives a mutation discarding its flight — the
/// mutation-finished notify wakes it, it pokes a fresh flight, and returns.
#[tokio::test(start_paused = true)]
async fn wait_loop_survives_mutation_interrupt() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));
    let fetcher = {
        let calls = Arc::clone(&calls);
        move |_key: &'static str| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok::<u32, String>(1)
                } else {
                    Ok(2)
                }
            }
        }
    };
    let fetch_task = tokio::spawn({
        let client = client.clone();
        async move { client.fetch("k", fetcher, ReadPolicy::EnsureFresh).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;

    let mutated = client
        .mutate::<_, u32, String, _>(
            "k",
            MutateOptions {
                optimistic: None,
                rollback_on_error: true,
                populate: false,
                revalidate: false,
            },
            async { Ok(None) },
        )
        .await;
    assert!(mutated.is_ok());

    let value = fetch_task
        .await
        .expect("fetch task not cancelled")
        .expect("second flight succeeds");
    assert_eq!(*value, 2, "waiter converges on the poked flight");
}

/// Optimistic value is visible while the mutation runs and rolls back on
/// error.
#[tokio::test(start_paused = true)]
async fn mutate_optimistic_rollback_end_to_end() {
    let client = client();
    let noop = |_key: &'static str| std::future::ready(Ok::<u32, String>(99));
    client.set::<_, u32, String>("k", 1);
    let handle = client.subscribe("k", noop, Default::default());
    assert!(!handle.snapshot().is_optimistic);
    assert!(!handle.snapshot().is_mutating);

    let (release, gate) = tokio::sync::oneshot::channel::<()>();
    let mutate_task = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .mutate::<_, u32, String, _>(
                    "k",
                    MutateOptions {
                        optimistic: Some(5),
                        rollback_on_error: true,
                        populate: true,
                        revalidate: false,
                    },
                    async move {
                        gate.await.expect("gate released");
                        Err("boom".to_string())
                    },
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;

    let state = handle.snapshot();
    assert!(state.is_optimistic);
    assert!(state.is_mutating);
    assert!(!state.is_validating);
    let optimistic = client
        .fetch("k", noop, ReadPolicy::CacheOnly)
        .await
        .expect("optimistic value cached");
    assert_eq!(
        *optimistic, 5,
        "optimistic value visible during the mutation"
    );

    release.send(()).expect("mutation still waiting");
    let result = mutate_task.await.expect("mutate task not cancelled");
    assert_eq!(result.expect_err("mutation failed").as_str(), "boom");

    let state = handle.snapshot();
    assert!(!state.is_optimistic);
    assert!(!state.is_mutating);
    let rolled_back = client
        .fetch("k", noop, ReadPolicy::CacheOnly)
        .await
        .expect("rolled-back value cached");
    assert_eq!(*rolled_back, 1);
}

/// A populate mutation writes its result; the caller gets the same Arc.
#[tokio::test(start_paused = true)]
async fn mutate_populate_writes_result() {
    let client = client();
    let noop = |_key: &'static str| std::future::ready(Ok::<u32, String>(99));

    let result = client
        .mutate::<_, u32, String, _>(
            "k",
            MutateOptions {
                revalidate: false,
                ..MutateOptions::default()
            },
            async { Ok(Some(10)) },
        )
        .await
        .expect("mutation succeeds")
        .expect("mutation produced a value");
    assert_eq!(*result, 10);

    let cached = client
        .fetch("k", noop, ReadPolicy::CacheOnly)
        .await
        .expect("populated");
    assert_eq!(*cached, 10);
}

/// A dropped mutate future aborts the mutation instead of wedging the
/// entry (cancel safety).
#[tokio::test(start_paused = true)]
async fn cancelled_mutation_releases_the_entry() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));
    client.set::<_, u32, String>("k", 1);
    let handle = client.subscribe("k", counting_fetcher(&calls), Default::default());

    let mutate_task = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .mutate::<_, u32, String, _>(
                    "k",
                    MutateOptions {
                        optimistic: Some(5),
                        rollback_on_error: true,
                        populate: true,
                        revalidate: false,
                    },
                    std::future::pending::<Result<Option<u32>, String>>(),
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(handle.snapshot().is_optimistic);
    assert!(handle.snapshot().is_mutating);
    mutate_task.abort();
    let _ = mutate_task.await;
    assert!(!handle.snapshot().is_optimistic);
    assert!(!handle.snapshot().is_mutating);

    let value = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("entry not wedged by the cancelled mutation");
    // The optimistic write rolled back and EnsureFresh revalidated normally.
    assert_eq!(*value, 1);
}

/// Mutation activity and the displayed optimistic overlay are independent.
#[tokio::test(start_paused = true)]
async fn mutation_query_state_tracks_activity_and_retained_overlay() {
    for (optimistic, populate) in [(None, true), (Some(5), true), (Some(5), false)] {
        let client = client();
        let noop = |_key: &'static str| std::future::ready(Ok::<u32, String>(99));
        client.set::<_, u32, String>("k", 1);
        let handle = client.subscribe("k", noop, Default::default());
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .mutate::<_, u32, String, _>(
                        "k",
                        MutateOptions {
                            optimistic,
                            populate,
                            revalidate: false,
                            ..MutateOptions::default()
                        },
                        async move {
                            gate.await.expect("gate released");
                            Ok(Some(10))
                        },
                    )
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let active = handle.snapshot();
        assert!(active.is_mutating);
        assert_eq!(active.is_optimistic, optimistic.is_some());
        assert!(!active.is_loading);
        assert!(!active.is_validating);
        assert_eq!(active.data.as_deref(), Some(&optimistic.unwrap_or(1)));

        release.send(()).expect("mutation still waiting");
        task.await
            .expect("task not cancelled")
            .expect("mutation succeeds");
        let finished = handle.snapshot();
        assert!(!finished.is_mutating);
        assert_eq!(finished.is_optimistic, !populate);
        assert_eq!(
            finished.data.as_deref(),
            Some(&if populate { 10 } else { 5 })
        );

        client.set::<_, u32, String>("k", 20);
        let committed = handle.snapshot();
        assert!(!committed.is_optimistic);
        assert!(!committed.is_mutating);
        assert_eq!(committed.data.as_deref(), Some(&20));
    }
}
