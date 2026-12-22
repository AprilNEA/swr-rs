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

#[derive(Clone, Default)]
struct Gate(Rc<RefCell<(bool, Option<std::task::Waker>)>>);

impl Gate {
    fn ready(&self) {
        self.0.borrow_mut().0 = true;
    }

    fn release(&self) {
        let mut state = self.0.borrow_mut();
        state.0 = true;
        if let Some(waker) = state.1.take() {
            waker.wake();
        }
    }

    async fn wait(self) {
        std::future::poll_fn(move |cx| {
            let mut state = self.0.borrow_mut();
            if state.0 {
                std::task::Poll::Ready(())
            } else {
                state.1 = Some(cx.waker().clone());
                std::task::Poll::Pending
            }
        })
        .await;
    }
}

struct LoadDrop(Signal<u32>);
impl Drop for LoadDrop {
    fn drop(&mut self) {
        self.0.update(|n| *n += 1);
    }
}

#[component]
fn Remount() -> impl IntoElement {
    let cache =
        client_with(SwrClient::builder().cancellation_policy(CancellationPolicy::CancelWhenUnused));
    let visible = signal(true);
    let started = signal(0_u32);
    let finished = signal(0_u32);
    let dropped = signal(0_u32);
    let gates = Rc::new(RefCell::new(Vec::<Gate>::new()));
    let releases = gates.clone();
    let old_release = releases.clone();
    let saved = stored(None::<swr_nsh::Query<u32, ()>>);
    let old = stored(None::<swr_nsh::Query<u32, ()>>);
    let load = owner_fetcher(
        move |_: &'static str| {
            started.update(|n| *n += 1);
            let value = started.get_untracked();
            let gate = Gate::default();
            gates.borrow_mut().push(gate.clone());
            let guard = LoadDrop(dropped);
            async move {
                let _guard = guard;
                gate.wait().await;
                finished.update(|n| *n += 1);
                Ok(value)
            }
        },
        || (),
    );
    view()
        .child(text(move || {
            format!(
                "remount started {} finished {} dropped {}",
                started.get(),
                finished.get(),
                dropped.get(),
            )
        }))
        .child(when(
            move || visible.get() && cache.get().is_some(),
            move || {
                let load = load.clone();
                let query = cache
                    .query(move |c| Some(c.subscribe("remount", load.clone(), Default::default())));
                saved.replace(Some(query));
                text(move || {
                    let state = query.state().get();
                    assert!(state.as_ref().is_none_or(|s| s.error.is_none()));
                    let data = state.and_then(|s| s.data);
                    assert_ne!(
                        data.as_deref(),
                        Some(&1),
                        "obsolete reply reached the new view"
                    );
                    match data {
                        Some(value) => format!("remount value {value}"),
                        None => "remount loading".to_owned(),
                    }
                })
            },
        ))
        .child(action("ready and unmount", move || {
            // Make the reply ready without waking it; cancellation supplies the next wake.
            old_release.borrow()[0].ready();
            old.replace(saved.get());
            visible.set(false);
        }))
        .child(action("remount", move || visible.set(true)))
        .child(action("release remount", move || {
            releases.borrow().last().unwrap().release();
        }))
        .child(action("refresh remount", move || {
            assert_eq!(old.get().unwrap().revalidate(), RevalidateOutcome::NoEntry);
            assert_eq!(
                saved.get().unwrap().revalidate(),
                RevalidateOutcome::Started
            );
        }))
        .child(action("inspect remount", move || {
            let snapshot = cache.get().unwrap().peek::<_, u32, ()>("remount").unwrap();
            assert_eq!(snapshot.data.as_deref(), Some(&3));
            assert!(!snapshot.is_validating);
            assert!(snapshot.error.is_none());
        }))
}

#[test]
fn ready_old_reply_then_immediate_same_key_remount_and_refresh() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Remount>())).unwrap();
    app.wait_for("remount started 1 finished 0 dropped 0")?;
    app.press("id:ready and unmount")?;
    app.press("id:remount")?;
    app.wait_for("remount started 2 finished 0 dropped 1")?;
    assert!(app.shows("remount loading"));
    assert!(!app.shows("remount value 1"));
    app.press("id:release remount")?;
    app.wait_for("remount value 2")?;
    app.press("id:refresh remount")?;
    app.wait_for("remount started 3 finished 1 dropped 2")?;
    assert!(app.shows("remount value 2"));
    app.press("id:release remount")?;
    app.wait_for("remount value 3")?;
    app.wait_for("remount started 3 finished 2 dropped 3")?;
    app.press("id:inspect remount")?;
    Ok(())
}

#[component]
fn QueuedCancellation() -> impl IntoElement {
    use swr_core::Fetcher;
    let constructed = signal(0_u32);
    let result = signal(0_u32);
    let load = owner_fetcher(
        move |_: &'static str| {
            constructed.update(|n| *n += 1);
            async { Ok::<_, ()>(42_u32) }
        },
        || (),
    );
    view()
        .child(text(move || {
            format!(
                "queue constructed {} result {}",
                constructed.get(),
                result.get()
            )
        }))
        .child(action("queue cancellation", move || {
            let obsolete = load.fetch("queue");
            let current = load.fetch("queue");
            // NSH polls the older receiver task first. Its newly spawned children
            // run on the next pass, after this cancellation task.
            spawn(async move {
                assert_eq!(constructed.get_untracked(), 0);
                drop(obsolete);
                result.set(current.await.unwrap());
            });
        }))
}

#[test]
fn cancelled_owner_queue_request_does_not_construct_a_load() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<QueuedCancellation>())).unwrap();
    app.wait_for("queue constructed 0 result 0")?;
    app.press("id:queue cancellation")?;
    app.wait_for("queue constructed 1 result 42")
}
