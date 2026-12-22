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
    mutate_task.abort();
    let _ = mutate_task.await;

    let value = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("entry not wedged by the cancelled mutation");
    // The optimistic write rolled back and EnsureFresh revalidated normally.
    assert_eq!(*value, 1);
}
