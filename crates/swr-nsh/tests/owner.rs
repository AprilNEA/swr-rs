//! Owner-scoped loading, cancellation and teardown in the NSH engine.

#![cfg(not(target_arch = "wasm32"))]

use std::cell::RefCell;
use std::future::pending;
use std::rc::Rc;

use nsh_core::prelude::*;
use nsh_engine::{EngineConfig, Root};
use nsh_testing::Headless;
use swr_core::{CancellationPolicy, RevalidateOutcome, SwrClient};
use swr_nsh::{client, client_with, owner_fetcher};
use tokio::sync::{Notify, oneshot};

fn action(name: &'static str, run: impl Fn() + 'static) -> impl IntoElement {
    view().test_id(name).on_press(run).child(text(name))
}

#[component]
fn Parallel() -> impl IntoElement {
    let cache = client();
    let started = signal(0);
    let account = signal(1);
    let gate = Rc::new(Notify::new());
    let permit = gate.clone();
    let load = owner_fetcher(
        move |key: &'static str| {
            started.update(|n| *n += 1);
            let gate = gate.clone();
            async move {
                if key == "slow" {
                    gate.notified().await;
                }
                Ok(account.get())
            }
        },
        || "closed",
    );
    let bind = move |key| {
        let load = load.clone();
        cache.query(move |c| Some(c.subscribe(key, load.clone(), Default::default())))
    };
    let slow = bind("slow");
    let fast = bind("fast");
    view()
        .child(text(move || format!("started {}", started.get())))
        .child(text(move || {
            let slow = slow.state().get().and_then(|s| s.data);
            let fast = fast.state().get().and_then(|s| s.data);
            format!("{slow:?} / {fast:?}")
        }))
        .child(action("release", move || {
            account.set(2);
            permit.notify_one();
        }))
}

#[test]
fn owner_constructs_and_polls_non_send_loads_concurrently() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Parallel>())).unwrap();
    app.wait_for("started 2")?;
    app.wait_for("None / Some(1)")?;
    app.press("id:release")?;
    app.wait_for("Some(2) / Some(1)")?;
    assert!(app.shows("started 2"));
    Ok(())
}

#[component]
fn Shared() -> impl IntoElement {
    let cache =
        client_with(SwrClient::builder().cancellation_policy(CancellationPolicy::CancelWhenUnused));
    let a = signal(true);
    let b = signal(true);
    let status = signal("idle");
    let (tx, rx) = oneshot::channel::<()>();
    let guard = RefCell::new(Some(tx));
    spawn(async move {
        // This sender is held by the actual load, not by the SWR subscriber.
        assert!(rx.await.is_err());
        status.set("dropped");
    });
    let load = owner_fetcher(
        move |_: &'static str| {
            let guard = guard.borrow_mut().take().expect("must deduplicate");
            status.set("running");
            async move {
                let _guard = guard;
                pending::<Result<(), ()>>().await
            }
        },
        || (),
    );
    let watch = move |enabled: Signal<bool>| {
        let load = load.clone();
        cache.query(move |c| {
            enabled
                .get()
                .then(|| c.subscribe("sites", load.clone(), Default::default()))
        })
    };
    let _first = watch(a);
    let _second = watch(b);
    view()
        .child(text(move || status.get()))
        .child(action("first", move || a.set(false)))
        .child(action("second", move || b.set(false)))
}

#[test]
fn only_last_consumer_drops_the_underlying_owner_future() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Shared>())).unwrap();
    app.wait_for("running")?;
    app.press("id:first")?;
    assert!(app.shows("running"));
    app.press("id:second")?;
    app.wait_for("dropped")
}

#[component]
fn Expiring() -> impl IntoElement {
    let cache = client();
    let live = signal(true);
    let started = signal(false);
    let count = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let state = cache.query(|c| Some(c.observe::<_, (), u32>("sites", Default::default())));
    view()
        .child(when(
            move || live.get() && cache.get().is_some(),
            move || {
                let count = count.clone();
                let load = owner_fetcher(
                    move |_: &'static str| {
                        started.set(true);
                        pending::<Result<(), u32>>()
                    },
                    move || count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1,
                );
                let _query = cache
                    .query(move |c| Some(c.subscribe("sites", load.clone(), Default::default())));
                text(move || if started.get() { "started" } else { "idle" })
            },
        ))
        .child(action("dispose", move || live.set(false)))
        .child(action("again", move || {
            assert_eq!(state.revalidate(), RevalidateOutcome::Started);
        }))
        .child(text(move || {
            let failure = state.state().get().and_then(|s| s.error);
            format!("closed {failure:?}")
        }))
}

#[test]
fn closing_the_owner_answers_pending_and_subsequent_reads() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Expiring>())).unwrap();
    app.wait_for("started")?;
    app.press("id:dispose")?;
    app.wait_for("closed Some(1)")?;
    app.press("id:again")?;
    app.wait_for("closed Some(2)")
}
