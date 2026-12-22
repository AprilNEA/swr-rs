//! Adapter tests on GPUI's deterministic test executor: the Runtime wiring
//! (fetch, virtual-clock timers) and the Query → entity bridge.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use gpui::TestAppContext;
use swr_core::{FetchError, QueryOptions, ReadPolicy, RevalidateOutcome, SwrClient};
use swr_gpui_pre::{GpuiRuntime, Query};

fn counting_fetcher(
    calls: &Arc<AtomicU32>,
) -> impl Fn(&'static str) -> std::future::Ready<Result<u32, String>> + Clone + use<> {
    let calls = Arc::clone(calls);
    move |_key| std::future::ready(Ok(calls.fetch_add(1, Ordering::SeqCst) + 1))
}

fn short_gc_client(cx: &TestAppContext) -> SwrClient {
    SwrClient::builder()
        .default_options(QueryOptions {
            gc_time: Duration::from_secs(5),
            ..QueryOptions::default()
        })
        .build(Arc::new(GpuiRuntime::from(cx.executor())))
}

#[gpui::test]
async fn fetch_runs_on_the_gpui_executor(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    let calls = Arc::new(AtomicU32::new(0));

    let value = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("first load");
    assert_eq!(*value, 1);

    // Fresh within stale_time: served from the cache.
    let cached = client
        .fetch(
            "k",
            counting_fetcher(&calls),
            ReadPolicy::StaleWhileRevalidate,
        )
        .await
        .expect("cache hit");
    assert_eq!(*cached, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one upstream call");
}

#[gpui::test]
async fn gc_runs_on_the_virtual_clock(cx: &mut TestAppContext) {
    let client = short_gc_client(cx);
    let calls = Arc::new(AtomicU32::new(0));

    let value = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::EnsureFresh)
        .await
        .expect("load");
    assert_eq!(*value, 1);

    cx.executor().advance_clock(Duration::from_secs(6));
    cx.run_until_parked();

    let miss = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::CacheOnly)
        .await;
    assert!(
        matches!(miss, Err(FetchError::Miss)),
        "idle entry collected once the virtual clock passed gc_time"
    );
}

#[gpui::test]
async fn refresh_ticks_on_the_virtual_clock(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    let calls = Arc::new(AtomicU32::new(0));

    let handle = client.subscribe::<_, u32, String, _>(
        "k",
        counting_fetcher(&calls),
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..QueryOptions::default()
        },
    );
    cx.run_until_parked();
    assert_eq!(calls.load(Ordering::SeqCst), 1, "initial load");

    cx.executor().advance_clock(Duration::from_secs(12));
    cx.run_until_parked();
    assert_eq!(calls.load(Ordering::SeqCst), 3, "refreshes at t+5 and t+10");
    drop(handle);
}

#[gpui::test]
async fn query_bridges_changes_into_entity_state(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    let calls = Arc::new(AtomicU32::new(0));

    let query = cx.update(|cx| {
        let handle = client.subscribe::<_, u32, String, _>(
            "k",
            counting_fetcher(&calls),
            QueryOptions::default(),
        );
        Query::from_handle(handle, cx)
    });
    cx.run_until_parked();
    cx.update(|cx| {
        let state = query.read(cx);
        assert_eq!(state.data.as_deref(), Some(&1), "first load applied");
        assert!(!state.is_validating);
    });

    // Local writes flow through the watcher into the entity.
    client.set::<_, u32, String>("k", 42);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&42)));

    // revalidate() works from the erased key.
    assert_eq!(query.revalidate(), RevalidateOutcome::Started);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&2)));
}

#[gpui::test]
async fn same_key_in_another_cache_does_not_affect_the_query(cx: &mut TestAppContext) {
    let original = cx.update(|cx| swr_gpui_pre::client(cx));
    let other = cx.update(|cx| swr_gpui_pre::client(cx));
    let original_calls = Arc::new(AtomicU32::new(0));
    let other_calls = Arc::new(AtomicU32::new(0));

    // Both clients have an active entry under the same key, so a refresh sent
    // to the wrong client would actually run its fetcher.
    let other_handle = other.subscribe::<_, u32, String, _>(
        "k",
        counting_fetcher(&other_calls),
        QueryOptions::default(),
    );
    let query = cx.update(|cx| {
        let handle = original.subscribe::<_, u32, String, _>(
            "k",
            counting_fetcher(&original_calls),
            QueryOptions::default(),
        );
        Query::from_handle(handle, cx)
    });
    cx.run_until_parked();
    assert_eq!(original_calls.load(Ordering::SeqCst), 1);
    assert_eq!(other_calls.load(Ordering::SeqCst), 1);
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&1)));

    other.set::<_, u32, String>("k", 99);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&1)));
    original.set::<_, u32, String>("k", 42);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&42)));

    assert_eq!(query.revalidate(), RevalidateOutcome::Started);
    cx.run_until_parked();
    assert_eq!(original_calls.load(Ordering::SeqCst), 2);
    assert_eq!(other_calls.load(Ordering::SeqCst), 1);
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&2)));
    assert_eq!(other_handle.snapshot().data.as_deref(), Some(&99));
}

#[gpui::test]
async fn dropping_the_query_unsubscribes(cx: &mut TestAppContext) {
    let client = short_gc_client(cx);
    let calls = Arc::new(AtomicU32::new(0));

    let query = cx.update(|cx| {
        let handle = client.subscribe::<_, u32, String, _>(
            "k",
            counting_fetcher(&calls),
            QueryOptions {
                // gc_time aggregates as the max across subscribers and touches; the
                // default 300s would out-vote the client's 5s default.
                gc_time: Duration::from_secs(5),
                ..QueryOptions::default()
            },
        );
        Query::from_handle(handle, cx)
    });
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&1)));

    drop(query);
    cx.run_until_parked();
    cx.executor().advance_clock(Duration::from_secs(6));
    cx.run_until_parked();

    let miss = client
        .fetch("k", counting_fetcher(&calls), ReadPolicy::CacheOnly)
        .await;
    assert!(
        matches!(miss, Err(FetchError::Miss)),
        "watcher cancelled, handle dropped, entry GC'd"
    );
}

#[gpui::test]
async fn query_reports_inflight_missing_fetcher_and_closed_client(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    let pending = cx.update(|cx| {
        Query::from_handle(
            client.subscribe(
                "pending",
                |_: &'static str| std::future::pending::<Result<u32, String>>(),
                QueryOptions::default(),
            ),
            cx,
        )
    });
    assert_eq!(pending.revalidate(), RevalidateOutcome::AlreadyInFlight);

    let observer = cx.update(|cx| {
        Query::from_handle(
            client.observe::<_, u32, String>("observer", Default::default()),
            cx,
        )
    });
    assert_eq!(observer.revalidate(), RevalidateOutcome::NoFetcher);
    drop(client);
    assert_eq!(pending.revalidate(), RevalidateOutcome::ClientGone);
    assert_eq!(observer.revalidate(), RevalidateOutcome::ClientGone);
}

#[gpui::test]
async fn observe_receives_latest_state_and_failed_refresh(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    client.set::<_, u32, String>("observed", 1);
    let query = cx.update(|cx| {
        Query::from_handle(
            client.subscribe(
                "observed",
                |_: &'static str| std::future::ready(Err::<u32, String>("offline".into())),
                QueryOptions::default(),
            ),
            cx,
        )
    });
    cx.run_until_parked();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _observer = cx.update(|cx| {
        let seen = seen.clone();
        cx.observe(query.state(), move |entity, cx| {
            let state = entity.read(cx);
            seen.lock().unwrap().push((
                state.data.as_deref().copied(),
                state.error.as_deref().cloned(),
                state.is_validating,
            ));
        })
    });

    // Do not poll between writes: intermediate snapshots may coalesce.
    for value in 2..=100 {
        client.set::<_, u32, String>("observed", value);
    }
    cx.run_until_parked();
    assert_eq!(seen.lock().unwrap().last(), Some(&(Some(100), None, false)));
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&100)));

    assert_eq!(query.revalidate(), RevalidateOutcome::Started);
    cx.run_until_parked();
    assert_eq!(
        seen.lock().unwrap().last(),
        Some(&(Some(100), Some("offline".into()), false))
    );
}

#[derive(Default)]
struct Gate {
    value: std::sync::Mutex<Option<u32>>,
    waker: std::sync::Mutex<Option<std::task::Waker>>,
    started: AtomicU32,
    dropped: AtomicU32,
}

impl Gate {
    fn release(&self, value: u32) {
        *self.value.lock().unwrap() = Some(value);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

struct GatedRead(Arc<Gate>);

impl std::future::Future for GatedRead {
    type Output = Result<u32, String>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        *self.0.waker.lock().unwrap() = Some(cx.waker().clone());
        match *self.0.value.lock().unwrap() {
            Some(value) => std::task::Poll::Ready(Ok(value)),
            None => std::task::Poll::Pending,
        }
    }
}

impl Drop for GatedRead {
    fn drop(&mut self) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

fn gated_query(
    cx: &mut TestAppContext,
    client: &SwrClient,
    gate: &Arc<Gate>,
) -> Query<u32, String> {
    let gate = gate.clone();
    cx.update(|cx| {
        Query::from_handle(
            client.subscribe(
                "gated",
                move |_: &'static str| {
                    gate.started.fetch_add(1, Ordering::SeqCst);
                    GatedRead(gate.clone())
                },
                QueryOptions::default(),
            ),
            cx,
        )
    })
}

#[gpui::test]
async fn last_pending_query_cancels_even_with_retained_state_and_can_resubscribe(
    cx: &mut TestAppContext,
) {
    let client = SwrClient::builder()
        .cancellation_policy(swr_core::CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(GpuiRuntime::from(cx.executor())));
    let old = Arc::new(Gate::default());
    let first = gated_query(cx, &client, &old);
    let second = gated_query(cx, &client, &old);
    cx.run_until_parked();
    assert_eq!(old.started.load(Ordering::SeqCst), 1, "shared flight");
    let retained = second.state().clone();
    let notifications = Arc::new(AtomicU32::new(0));
    let _observer = cx.update(|cx| {
        let notifications = notifications.clone();
        cx.observe(&retained, move |_, _| {
            notifications.fetch_add(1, Ordering::SeqCst);
        })
    });
    drop(first);
    cx.run_until_parked();
    assert_eq!(
        old.dropped.load(Ordering::SeqCst),
        0,
        "one consumer remains"
    );
    drop(second);
    cx.run_until_parked();
    assert_eq!(
        old.dropped.load(Ordering::SeqCst),
        1,
        "last consumer cancels"
    );
    assert!(
        !client
            .peek::<_, u32, String>("gated")
            .unwrap()
            .is_validating
    );
    let before = notifications.load(Ordering::SeqCst);

    let fresh = Arc::new(Gate::default());
    let replacement = gated_query(cx, &client, &fresh);
    cx.run_until_parked();
    assert_eq!(fresh.started.load(Ordering::SeqCst), 1);
    old.release(7);
    cx.run_until_parked();
    cx.update(|cx| {
        assert!(replacement.read(cx).data.is_none());
        assert!(replacement.read(cx).is_validating);
    });
    fresh.release(42);
    cx.run_until_parked();
    cx.update(|cx| {
        assert_eq!(replacement.read(cx).data.as_deref(), Some(&42));
        assert!(!replacement.read(cx).is_validating);
        assert_eq!(retained.read(cx).data.as_deref(), None);
    });
    assert_eq!(notifications.load(Ordering::SeqCst), before);
    assert_eq!(
        client
            .peek::<_, u32, String>("gated")
            .unwrap()
            .data
            .as_deref(),
        Some(&42)
    );
}

#[gpui::test]
async fn dropping_before_watcher_poll_unsubscribes(cx: &mut TestAppContext) {
    let client = SwrClient::builder()
        .cancellation_policy(swr_core::CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(GpuiRuntime::from(cx.executor())));
    let gate = Arc::new(Gate::default());
    let query = gated_query(cx, &client, &gate);
    let retained = query.state().clone();
    let notifications = Arc::new(AtomicU32::new(0));
    let _observer = cx.update(|cx| {
        let notifications = notifications.clone();
        cx.observe(&retained, move |_, _| {
            notifications.fetch_add(1, Ordering::SeqCst);
        })
    });
    drop(query);
    cx.run_until_parked();
    assert!(
        !client
            .peek::<_, u32, String>("gated")
            .unwrap()
            .is_validating
    );
    client.set::<_, u32, String>("gated", 99);
    cx.run_until_parked();
    assert_eq!(notifications.load(Ordering::SeqCst), 0);
    cx.update(|cx| assert_eq!(retained.read(cx).data.as_deref(), None));
}

#[gpui::test]
async fn default_policy_finishes_pending_read_after_query_drop(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui_pre::client(cx));
    let gate = Arc::new(Gate::default());
    let query = gated_query(cx, &client, &gate);
    cx.run_until_parked();
    assert_eq!(gate.started.load(Ordering::SeqCst), 1);
    let retained = query.state().clone();
    drop(query);
    cx.run_until_parked();
    assert_eq!(gate.dropped.load(Ordering::SeqCst), 0);
    gate.release(9);
    cx.run_until_parked();
    assert_eq!(gate.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(
        client
            .peek::<_, u32, String>("gated")
            .unwrap()
            .data
            .as_deref(),
        Some(&9)
    );
    cx.update(|cx| assert_eq!(retained.read(cx).data.as_deref(), None));
}
