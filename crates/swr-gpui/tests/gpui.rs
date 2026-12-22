//! Adapter tests on GPUI's deterministic test executor: the Runtime wiring
//! (fetch, virtual-clock timers) and the Query → entity bridge.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use gpui::TestAppContext;
use swr_core::{
    CancellationPolicy, FetchError, QueryOptions, ReadPolicy, RevalidateOutcome, SwrClient,
};
use swr_gpui::{GpuiRuntime, Query};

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
    let client = cx.update(|cx| swr_gpui::client(cx));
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
    let client = cx.update(|cx| swr_gpui::client(cx));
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
    let client = cx.update(|cx| swr_gpui::client(cx));
    let calls = Arc::new(AtomicU32::new(0));

    let query = cx.update(|cx| {
        let handle = client.subscribe::<_, u32, String, _>(
            "k",
            counting_fetcher(&calls),
            QueryOptions::default(),
        );
        Query::from_handle(handle, cx)
    });
    let observed = Rc::new(RefCell::new(Vec::new()));
    let _subscription = cx.update(|cx| {
        let observed = Rc::clone(&observed);
        cx.observe(query.state(), move |entity, cx| {
            observed
                .borrow_mut()
                .push(entity.read(cx).data.as_deref().copied());
        })
    });
    cx.run_until_parked();
    cx.update(|cx| {
        let state = query.read(cx);
        assert_eq!(state.data.as_deref(), Some(&1), "first load applied");
        assert!(!state.is_validating);
    });

    // Local writes flow through the watcher into the entity.
    observed.borrow_mut().clear();
    client.set::<_, u32, String>("k", 40);
    client.set::<_, u32, String>("k", 41);
    client.set::<_, u32, String>("k", 42);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&42)));
    assert_eq!(
        observed.borrow().last(),
        Some(&Some(42)),
        "observe sees the latest snapshot; intermediate updates may coalesce"
    );

    // revalidate() works from the erased key.
    assert_eq!(query.revalidate(), RevalidateOutcome::Started);
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(query.read(cx).data.as_deref(), Some(&2)));
}

#[gpui::test]
async fn same_key_in_another_cache_does_not_affect_the_query(cx: &mut TestAppContext) {
    let original = cx.update(|cx| swr_gpui::client(cx));
    let other = cx.update(|cx| swr_gpui::client(cx));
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
    let client = cx.update(|cx| swr_gpui::client(cx));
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

#[derive(Clone, Default)]
struct Gate {
    state: Arc<std::sync::Mutex<GateState>>,
    loads: Arc<AtomicU32>,
    drops: Arc<AtomicU32>,
}

#[derive(Default)]
struct GateState {
    result: Option<Result<u32, String>>,
    waker: Option<std::task::Waker>,
}

struct DropCount(Arc<AtomicU32>);

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Gate {
    fn load(&self) -> impl std::future::Future<Output = Result<u32, String>> + Send + use<> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        let state = Arc::clone(&self.state);
        let guard = DropCount(Arc::clone(&self.drops));
        async move {
            let _guard = guard;
            std::future::poll_fn(move |cx| {
                let mut state = state.lock().unwrap();
                if let Some(result) = state.result.take() {
                    std::task::Poll::Ready(result)
                } else {
                    state.waker = Some(cx.waker().clone());
                    std::task::Poll::Pending
                }
            })
            .await
        }
    }

    fn release(&self, result: Result<u32, String>) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.result = Some(result);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn gated_query(cx: &mut TestAppContext, client: &SwrClient, gate: &Gate) -> Query<u32, String> {
    let gate = gate.clone();
    cx.update(|cx| {
        Query::from_handle(
            client.subscribe(
                "gated",
                move |_: &'static str| gate.load(),
                QueryOptions::default(),
            ),
            cx,
        )
    })
}

#[gpui::test]
async fn failed_refresh_notifies_observers_and_keeps_previous_data(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui::client(cx));
    client.set::<_, u32, String>("gated", 7);
    let gate = Gate::default();
    let query = gated_query(cx, &client, &gate);
    let observed = Rc::new(RefCell::new(Vec::new()));
    let _subscription = cx.update(|cx| {
        let observed = Rc::clone(&observed);
        cx.observe(query.state(), move |entity, cx| {
            let state = entity.read(cx);
            observed.borrow_mut().push((
                state.data.as_deref().copied(),
                state.error.as_deref().cloned(),
                state.is_validating,
            ));
        })
    });
    assert_eq!(query.revalidate(), RevalidateOutcome::Started);
    cx.run_until_parked();
    gate.release(Err("offline".into()));
    cx.run_until_parked();
    assert_eq!(
        observed.borrow().last(),
        Some(&(Some(7), Some("offline".into()), false))
    );
    cx.update(|cx| {
        assert_eq!(query.read(cx).data.as_deref(), Some(&7));
        assert_eq!(
            query.read(cx).error.as_deref().map(String::as_str),
            Some("offline")
        );
    });
}

#[gpui::test]
async fn last_query_cancels_pending_read_even_when_state_is_retained(cx: &mut TestAppContext) {
    let client = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(GpuiRuntime::from(cx.executor())));
    let old_gate = Gate::default();
    let first = gated_query(cx, &client, &old_gate);
    let second = gated_query(cx, &client, &old_gate);
    let retained = second.state().clone();
    let notifications = Rc::new(RefCell::new(0));
    let _subscription = cx.update(|cx| {
        let notifications = Rc::clone(&notifications);
        cx.observe(&retained, move |_, _| *notifications.borrow_mut() += 1)
    });
    cx.run_until_parked();
    assert_eq!(second.revalidate(), RevalidateOutcome::AlreadyInFlight);
    drop(first);
    cx.run_until_parked();
    assert_eq!(
        old_gate.drops.load(Ordering::SeqCst),
        0,
        "one consumer remains"
    );
    drop(second);
    cx.run_until_parked();
    assert_eq!(
        old_gate.drops.load(Ordering::SeqCst),
        1,
        "last consumer cancels the loader"
    );
    let before = *notifications.borrow();

    let new_gate = Gate::default();
    let replacement = gated_query(cx, &client, &new_gate);
    cx.run_until_parked();
    old_gate.release(Ok(99));
    cx.run_until_parked();
    cx.update(|cx| {
        assert!(
            replacement.read(cx).data.is_none(),
            "old flight cannot publish"
        )
    });
    new_gate.release(Ok(23));
    cx.run_until_parked();
    cx.update(|cx| {
        assert_eq!(replacement.read(cx).data.as_deref(), Some(&23));
        assert!(!replacement.read(cx).is_validating);
        assert!(
            retained.read(cx).data.is_none(),
            "retained state is not a subscription"
        );
    });
    assert_eq!(
        *notifications.borrow(),
        before,
        "destroyed query no longer notifies"
    );
}

#[gpui::test]
async fn default_policy_finishes_pending_read_after_query_drop(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui::client(cx));
    let gate = Gate::default();
    let query = gated_query(cx, &client, &gate);
    let retained = query.state().clone();
    cx.run_until_parked();
    drop(query);
    cx.run_until_parked();
    assert_eq!(
        gate.drops.load(Ordering::SeqCst),
        0,
        "KeepRunning is the default"
    );
    gate.release(Ok(31));
    cx.run_until_parked();
    assert_eq!(gate.drops.load(Ordering::SeqCst), 1);
    let replacement = gated_query(cx, &client, &gate);
    cx.run_until_parked();
    cx.update(|cx| {
        assert_eq!(replacement.read(cx).data.as_deref(), Some(&31));
        assert!(!replacement.read(cx).is_validating);
        assert!(retained.read(cx).data.is_none());
    });
}

struct ObservingView {
    query: Query<u32, String>,
    rendered: Rc<RefCell<Vec<Option<u32>>>>,
}

impl gpui::Render for ObservingView {
    fn render(
        &mut self,
        _: &mut gpui::Window,
        cx: &mut gpui::Context<Self>,
    ) -> impl gpui::IntoElement {
        self.rendered
            .borrow_mut()
            .push(self.query.read(cx).data.as_deref().copied());
        gpui::div()
    }
}

#[gpui::test]
async fn observe_notification_renders_the_latest_value(cx: &mut TestAppContext) {
    let client = cx.update(|cx| swr_gpui::client(cx));
    let rendered = Rc::new(RefCell::new(Vec::new()));
    let gate = Gate::default();
    let (_, cx) = cx.add_window_view(|_, cx| {
        let query = Query::from_handle(
            client.subscribe(
                "gated",
                move |_: &'static str| gate.load(),
                QueryOptions::default(),
            ),
            cx,
        );
        cx.observe(query.state(), |_, _, cx| cx.notify()).detach();
        ObservingView {
            query,
            rendered: Rc::clone(&rendered),
        }
    });
    rendered.borrow_mut().clear();
    client.set::<_, u32, String>("gated", 50);
    cx.run_until_parked();
    assert_eq!(
        rendered.borrow().last(),
        Some(&Some(50)),
        "observe schedules a real render with new data"
    );
}

#[gpui::test]
async fn dropping_query_before_watcher_poll_releases_its_handle(cx: &mut TestAppContext) {
    let client = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(GpuiRuntime::from(cx.executor())));
    let gate = Gate::default();
    let query = gated_query(cx, &client, &gate);
    let retained = query.state().clone();
    drop(query);
    cx.run_until_parked();
    assert_eq!(
        gate.loads.load(Ordering::SeqCst),
        0,
        "cancelled before constructing the loader"
    );
    assert_eq!(gate.drops.load(Ordering::SeqCst), 0);
    gate.release(Ok(99));
    cx.run_until_parked();
    cx.update(|cx| assert!(retained.read(cx).data.is_none()));
    let replacement_gate = Gate::default();
    let replacement = gated_query(cx, &client, &replacement_gate);
    cx.run_until_parked();
    replacement_gate.release(Ok(32));
    cx.run_until_parked();
    cx.update(|cx| assert_eq!(replacement.read(cx).data.as_deref(), Some(&32)));
}
