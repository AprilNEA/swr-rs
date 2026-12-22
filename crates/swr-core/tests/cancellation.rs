//! Deterministic cancellation tests: manually poll callers and gate each flight.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{
    CacheWrite, CancellationPolicy, Fetcher, IntoSegments, MutateOptions, QueryOptions, ReadPolicy,
    RemoteResource, Resource, Retry, RetryPolicy, SwrClient,
};
use tokio::sync::oneshot;

mod common;
mod loader;

use common::TestRuntime;
use loader::{Loader, pending, settle};

fn client(policy: CancellationPolicy) -> SwrClient {
    SwrClient::builder()
        .cancellation_policy(policy)
        .default_options(options())
        .build(Arc::new(TestRuntime))
}

fn options() -> QueryOptions {
    QueryOptions {
        gc_time: Duration::from_secs(5),
        ..QueryOptions::default()
    }
}

fn idle(client: &SwrClient) {
    let state = client.peek::<_, u32, String>("k").expect("cached entry");
    assert!(!state.is_validating);
    assert!(state.error.is_none());
}

#[tokio::test(start_paused = true)]
async fn default_subscriber_flight_stays_detached() {
    assert_eq!(
        CancellationPolicy::default(),
        CancellationPolicy::KeepRunning
    );
    let client = common::client();
    let loader = Loader::new(&client);
    let gate = loader.gate();
    let handle = client.subscribe("k", loader.fetcher(), options());
    drop(handle);
    settle().await;
    assert_eq!(loader.starts(), 1);
    assert_eq!(loader.drops(), 0);
    gate.send(Ok(7)).unwrap();
    settle().await;
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&7)
    );
}

#[tokio::test(start_paused = true)]
async fn last_subscriber_cancels_before_first_task_poll() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let _gate = loader.gate();
    let handle = client.subscribe("k", loader.fetcher(), options());
    drop(handle);
    idle(&client);
    settle().await;
    assert_eq!(
        loader.starts(),
        0,
        "even the fetcher constructor was not called"
    );
    tokio::time::advance(Duration::from_secs(6)).await;
    settle().await;
    assert!(
        client.peek::<_, u32, String>("k").is_none(),
        "cancellation enables GC"
    );
}

#[tokio::test(start_paused = true)]
async fn subscribers_share_until_last_drop_and_resubscribe_starts_fresh() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let old = loader.gate();
    let first = client.subscribe("k", loader.fetcher(), options());
    let second = client.subscribe_eq("k", loader.fetcher(), options());
    settle().await;
    drop(first);
    settle().await;
    assert_eq!(loader.starts(), 1);
    assert_eq!(loader.drops(), 0);
    drop(second);
    idle(&client);
    // Resubscribe before the old task processes cancellation. Signals must
    // belong to the flight, not the key, and cannot abort this new flight.
    let fresh = loader.gate();
    let handle = client.subscribe("k", loader.fetcher(), options());
    settle().await;
    assert_eq!(loader.starts(), 2);
    assert_eq!(loader.drops(), 1);
    assert!(old.send(Ok(1)).is_err());
    fresh.send(Ok(2)).unwrap();
    settle().await;
    assert_eq!(handle.snapshot().data.as_deref(), Some(&2));
    assert!(!handle.snapshot().is_validating);
}

#[tokio::test(start_paused = true)]
async fn direct_fetch_and_fetch_eq_waiters_share_until_last_drop() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let gate = loader.gate();
    let mut first = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    let mut second = Box::pin(client.fetch_eq("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(first.as_mut()).await;
    pending(second.as_mut()).await;
    settle().await;
    drop(first);
    settle().await;
    assert_eq!(loader.drops(), 0);
    assert_eq!(loader.starts(), 1);
    drop(second);
    idle(&client);
    settle().await;
    assert_eq!(loader.drops(), 1);
    assert!(gate.send(Ok(1)).is_err());
}

#[tokio::test(start_paused = true)]
async fn subscriber_and_waiter_each_keep_shared_flight_alive() {
    for subscriber_leaves_first in [false, true] {
        let client = client(CancellationPolicy::CancelWhenUnused);
        let loader = Loader::new(&client);
        let gate = loader.gate();
        let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
        pending(waiter.as_mut()).await;
        let handle = client.subscribe("k", loader.fetcher(), options());
        settle().await;
        if subscriber_leaves_first {
            drop(handle);
            settle().await;
            assert_eq!(loader.drops(), 0);
            gate.send(Ok(3)).unwrap();
            assert_eq!(*waiter.await.unwrap(), 3);
        } else {
            drop(waiter);
            settle().await;
            assert_eq!(loader.drops(), 0);
            gate.send(Ok(3)).unwrap();
            settle().await;
            assert_eq!(handle.snapshot().data.as_deref(), Some(&3));
        }
        idle(&client);
    }
}

#[tokio::test(start_paused = true)]
async fn direct_cancellation_before_start_and_unpolled_caller() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    drop(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    assert!(client.peek::<_, u32, String>("k").is_none());
    let _gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    drop(waiter);
    settle().await;
    idle(&client);
    assert_eq!(loader.starts(), 0);
}

#[tokio::test(start_paused = true)]
async fn fresh_swr_hit_does_not_keep_a_subscribers_poll_alive() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let binding = client.resource(Typed(loader.clone()));
    binding.set(5);
    let gate = loader.gate();
    let handle = binding.subscribe(QueryOptions {
        refresh_interval: Some(Duration::from_millis(100)),
        ..options()
    });
    settle().await;
    assert_eq!(loader.starts(), 0);
    tokio::time::advance(Duration::from_millis(110)).await;
    settle().await;
    assert_eq!(loader.starts(), 1);
    assert_eq!(
        *binding
            .fetch(ReadPolicy::StaleWhileRevalidate)
            .await
            .unwrap(),
        5
    );
    drop(handle);
    settle().await;
    assert_eq!(loader.drops(), 1);
    assert!(gate.send(Ok(99)).is_err());
    let state = binding.peek().unwrap();
    assert!(!state.is_validating);
    assert_eq!(state.data.as_deref(), Some(&5));
}

#[tokio::test(start_paused = true)]
async fn stale_immediate_refresh_retains_background_intent_even_when_joined() {
    for joined in [false, true] {
        let client = client(CancellationPolicy::CancelWhenUnused);
        let loader = Loader::new(&client);
        client.set::<_, u32, String>("k", 4);
        client.invalidate("k");
        let gate = loader.gate();
        let handle = joined.then(|| client.subscribe("k", loader.fetcher(), options()));
        let stale = client
            .fetch("k", loader.fetcher(), ReadPolicy::StaleWhileRevalidate)
            .await
            .unwrap();
        assert_eq!(*stale, 4);
        drop(handle);
        settle().await;
        assert_eq!(loader.drops(), 0);
        gate.send(Ok(5)).unwrap();
        settle().await;
        idle(&client);
        assert_eq!(
            client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
            Some(&5)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn stale_hit_during_a_write_keeps_the_invalidated_replacement_refresh_alive() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let binding = client.resource(Typed(loader.clone()));
    binding.set(5);
    let gate = loader.gate();
    binding
        .mutate(None, async {
            binding.invalidate();
            assert_eq!(
                *binding
                    .fetch(ReadPolicy::StaleWhileRevalidate)
                    .await
                    .unwrap(),
                5
            );
            assert!(!binding.peek().unwrap().is_validating);
            Ok::<_, ()>(((), CacheWrite::Replace(8)))
        })
        .await
        .unwrap();
    settle().await;
    assert_eq!(loader.starts(), 1);
    assert_eq!(binding.peek().unwrap().data.as_deref(), Some(&8));
    gate.send(Ok(9)).unwrap();
    settle().await;
    assert_eq!(binding.peek().unwrap().data.as_deref(), Some(&9));
}

#[tokio::test(start_paused = true)]
async fn idle_manual_revalidation_and_joined_waiter_do_not_cancel_background() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    client.set::<_, u32, String>("k", 4);
    // Register without starting network I/O.
    client
        .fetch("k", loader.fetcher(), ReadPolicy::CacheOnly)
        .await
        .unwrap();
    let gate = loader.gate();
    client.revalidate::<_, u32, String>("k");
    client.invalidate("other");
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    drop(waiter);
    settle().await;
    assert_eq!(loader.drops(), 0);
    gate.send(Ok(8)).unwrap();
    settle().await;
    idle(&client);
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&8)
    );
}

#[tokio::test(start_paused = true)]
async fn canceled_refresh_preserves_stale_data_and_error_without_retry() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    client.set::<_, u32, String>("k", 4);
    client.invalidate("k");
    let gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    drop(waiter);
    settle().await;
    assert!(gate.send(Err("late error".into())).is_err());
    idle(&client);
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&4)
    );
    let gate = loader.gate();
    let mut fresh = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(fresh.as_mut()).await;
    settle().await;
    gate.send(Ok(9)).unwrap();
    assert_eq!(
        *fresh.await.unwrap(),
        9,
        "canceled invalidation remains stale"
    );
}

fn retry_forever(attempts: &Arc<AtomicU32>) -> impl Fetcher<&'static str, u32, String> + use<> {
    let calls = Arc::clone(attempts);
    Retry::new(
        Arc::new(TestRuntime),
        move |_: &'static str| {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<u32, String>("transient".into()))
        },
        RetryPolicy {
            interval: Duration::from_secs(10),
            max_retries: None,
        },
    )
}

#[tokio::test(start_paused = true)]
async fn cancellation_stops_retry_backoff_without_error_commit() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let attempts = Arc::new(AtomicU32::new(0));
    let handle = client.subscribe("k", retry_forever(&attempts), options());
    settle().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    drop(handle);
    settle().await;
    idle(&client);
    tokio::time::advance(Duration::from_secs(100)).await;
    settle().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(client.peek::<_, u32, String>("k").is_none());
}

#[derive(Clone)]
struct Typed(Loader);

impl Resource for Typed {
    type Data = u32;
    type ReadError = String;

    fn segments(&self) -> impl IntoSegments {
        "typed"
    }
}

impl RemoteResource for Typed {
    async fn load(self) -> Result<u32, String> {
        self.0.load().await
    }
}

#[tokio::test(start_paused = true)]
async fn typed_waiter_and_observer_participate_in_cancellation() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let gate = loader.gate();
    let binding = client.resource(Typed(loader.clone()));
    let mut waiter = Box::pin(binding.fetch(ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    let observer = binding.observe(options());
    settle().await;
    drop(waiter);
    settle().await;
    assert_eq!(loader.drops(), 0);
    drop(observer);
    settle().await;
    assert_eq!(loader.drops(), 1);
    assert!(gate.send(Ok(3)).is_err());
    assert!(!binding.peek().unwrap().is_validating);
    let gate = loader.gate();
    let handle = binding.subscribe(options());
    settle().await;
    gate.send(Ok(4)).unwrap();
    settle().await;
    assert_eq!(handle.snapshot().data.as_deref(), Some(&4));
}

#[tokio::test(start_paused = true)]
async fn wait_poke_after_mutation_remains_consumer_owned() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let old = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    client
        .mutate::<_, u32, String, _>(
            "k",
            MutateOptions {
                optimistic: None,
                revalidate: false,
                populate: false,
                ..MutateOptions::default()
            },
            async { Ok(None) },
        )
        .await
        .unwrap();
    let fresh = loader.gate();
    pending(waiter.as_mut()).await;
    settle().await;
    assert_eq!(loader.starts(), 2);
    assert!(old.send(Ok(1)).is_err());
    drop(waiter);
    settle().await;
    idle(&client);
    assert_eq!(loader.drops(), 2);
    assert!(fresh.send(Ok(2)).is_err());
}

#[tokio::test(start_paused = true)]
async fn ready_old_result_racing_last_drop_cannot_commit_to_new_flight() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let old = loader.gate();
    let handle = client.subscribe("k", loader.fetcher(), options());
    settle().await;
    old.send(Ok(1)).unwrap();
    drop(handle); // response is ready, but its task has not run yet
    let fresh = loader.gate();
    let handle = client.subscribe("k", loader.fetcher(), options());
    settle().await;
    assert!(handle.snapshot().data.is_none());
    fresh.send(Ok(2)).unwrap();
    settle().await;
    assert_eq!(handle.snapshot().data.as_deref(), Some(&2));
}

#[tokio::test(start_paused = true)]
async fn pending_mutation_is_not_canceled_by_last_subscriber() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    client.set::<_, u32, String>("k", 1);
    let handle = client.observe::<_, u32, String>("k", options());
    let (tx, rx) = oneshot::channel();
    let mut mutation = Box::pin(client.mutate::<_, u32, String, _>(
        "k",
        MutateOptions {
            revalidate: false,
            ..MutateOptions::default()
        },
        async move {
            rx.await.unwrap();
            Ok(Some(8))
        },
    ));
    pending(mutation.as_mut()).await;
    drop(handle);
    tx.send(()).unwrap();
    assert_eq!(*mutation.await.unwrap().unwrap(), 8);
    idle(&client);
}

#[tokio::test(start_paused = true)]
async fn manual_intent_promotes_a_pending_no_subscriber_read() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    client.revalidate::<_, u32, String>("k");
    drop(waiter);
    settle().await;
    assert_eq!(loader.starts(), 1);
    assert_eq!(loader.drops(), 0);
    gate.send(Ok(11)).unwrap();
    settle().await;
    idle(&client);
    assert_eq!(
        client.peek::<_, u32, String>("k").unwrap().data.as_deref(),
        Some(&11)
    );
}

#[tokio::test(start_paused = true)]
async fn completed_but_unpolled_waiter_prevents_gc_until_return() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    let gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    gate.send(Ok(5)).unwrap();
    settle().await;
    tokio::time::advance(Duration::from_secs(6)).await;
    settle().await;
    assert!(client.peek::<_, u32, String>("k").is_some());
    assert_eq!(*waiter.await.unwrap(), 5);
    tokio::time::advance(Duration::from_secs(6)).await;
    settle().await;
    assert!(client.peek::<_, u32, String>("k").is_none());
}

#[tokio::test(start_paused = true)]
async fn cancellation_keeps_preexisting_read_error_and_stale_value() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let loader = Loader::new(&client);
    client.set::<_, u32, String>("k", 4);
    client.invalidate("k");
    let gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    gate.send(Err("previous".into())).unwrap();
    assert!(waiter.await.is_err());
    client.invalidate("k");
    let _gate = loader.gate();
    let mut waiter = Box::pin(client.fetch("k", loader.fetcher(), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    drop(waiter);
    settle().await;
    let state = client.peek::<_, u32, String>("k").unwrap();
    assert!(!state.is_validating);
    assert_eq!(state.data.as_deref(), Some(&4));
    assert_eq!(state.error.as_deref().map(String::as_str), Some("previous"));
}

#[tokio::test(start_paused = true)]
async fn direct_waiter_cancellation_also_stops_retry_backoff() {
    let client = client(CancellationPolicy::CancelWhenUnused);
    let attempts = Arc::new(AtomicU32::new(0));
    let mut waiter = Box::pin(client.fetch("k", retry_forever(&attempts), ReadPolicy::EnsureFresh));
    pending(waiter.as_mut()).await;
    settle().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    drop(waiter);
    settle().await;
    idle(&client);
    tokio::time::advance(Duration::from_secs(100)).await;
    settle().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}
