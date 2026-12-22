//! Headless tests for query subscriptions and reactive updates.

#![cfg(not(target_arch = "wasm32"))]

use std::future::pending;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};

use nsh_core::prelude::*;
use nsh_engine::{EngineConfig, Root};
use nsh_testing::Headless;
use swr_core::{IntoSegments, QueryHandle, Resource, RevalidateOutcome, SwrClient};
use swr_nsh::{Client, Query, client, observe};
use tokio::sync::Notify;

// No network or sleeps: each pending load only completes on a test action.
fn action(name: &'static str, f: impl Fn() + 'static) -> impl IntoElement {
    view().test_id(name).on_press(f).child(text(name))
}

#[component]
fn Inbox() -> impl IntoElement {
    let cache = client();
    let calls = Arc::new(AtomicU32::new(0));
    let gate = Arc::new(Notify::new());
    let permit = gate.clone();
    let subscribe = move |cache: &SwrClient| {
        let calls = calls.clone();
        let gate = gate.clone();
        Some(cache.subscribe(
            "inbox",
            move |_: &'static str| {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let gate = gate.clone();
                async move {
                    gate.notified().await;
                    if n == 2 { Err("offline") } else { Ok(n) }
                }
            },
            Default::default(),
        ))
    };
    let a = cache.query(subscribe.clone());
    let b = cache.query(subscribe);
    let describe = |q: Query<u32, &'static str>| {
        q.state().with(|s| {
            let Some(s) = s else { return "idle".to_owned() };
            if s.is_loading {
                return "loading".to_owned();
            }
            let count = s.data.as_deref().unwrap();
            if s.is_validating {
                format!("{count} refreshing")
            } else if let Some(error) = &s.error {
                format!("{count} {error}")
            } else {
                count.to_string()
            }
        })
    };
    view()
        .child(text(move || format!("{} / {}", describe(a), describe(b))))
        .child(action("finish", move || permit.notify_one()))
        .child(action("refresh", move || {
            assert_eq!(a.revalidate(), RevalidateOutcome::Started);
            assert_eq!(b.revalidate(), RevalidateOutcome::AlreadyInFlight);
        }))
}

#[test]
fn shared_fetch_refresh_error_and_retry() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Inbox>())).unwrap();
    app.wait_for("loading / loading")?;
    app.press("id:finish")?;
    app.wait_for("1 / 1")?;
    app.press("id:refresh")?;
    app.wait_for("1 refreshing / 1 refreshing")?;
    app.press("id:finish")?;
    app.wait_for("1 offline / 1 offline")?;
    app.press("id:refresh")?;
    app.press("id:finish")?;
    app.wait_for("3 / 3")
}

fn paused(c: &SwrClient, key: &'static str) -> QueryHandle<u32, ()> {
    c.subscribe(
        key,
        |_: &'static str| pending::<Result<u32, ()>>(),
        Default::default(),
    )
}

// Invalidating an active key starts its loader synchronously. Inactive entries
// stay stale, so this tests the real subscription count without a test hook.
fn active(c: &SwrClient, key: &'static str) -> bool {
    c.invalidate(key);
    c.peek::<_, u32, ()>(key).unwrap().is_validating
}

#[component]
fn Accounts() -> impl IntoElement {
    let cache = client();
    let selected = signal(Some("alpha"));
    let current = cache.query(move |c| Some(paused(c, selected.get()?)));
    let report = signal(String::new());
    view()
        .child(text(move || match current.state().get() {
            None => "disabled".to_owned(),
            Some(s) if s.is_loading => "loading".to_owned(),
            Some(s) if s.is_validating => format!("refreshing {}", s.data.unwrap()),
            Some(s) => format!("value {}", s.data.unwrap()),
        }))
        .child(text(move || report.get()))
        .child(action("fill", move || {
            cache.get().unwrap().set::<_, u32, ()>("alpha", 1)
        }))
        .child(action("switch", move || selected.set(Some("beta"))))
        .child(action("clear", move || selected.set(None)))
        .child(action("inspect", move || {
            let c = cache.get().unwrap();
            report.set(format!(
                "alpha={} beta={}",
                active(&c, "alpha"),
                active(&c, "beta")
            ));
        }))
        .child(action("write", move || {
            let c = cache.get().unwrap();
            c.set::<_, u32, ()>("beta", 2);
            c.set::<_, u32, ()>("alpha", 99);
        }))
        .child(action("refresh", move || {
            let expected = if selected.get_untracked().is_some() {
                RevalidateOutcome::Started
            } else {
                RevalidateOutcome::NoEntry
            };
            assert_eq!(current.revalidate(), expected);
        }))
}

#[test]
fn switching_keys_disposes_the_previous_watcher_and_retargets_refresh() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Accounts>())).unwrap();
    app.wait_for("loading")?;
    app.press("id:fill")?;
    app.wait_for("value 1")?;
    app.press("id:switch")?;
    app.wait_for("loading")?;
    app.press("id:inspect")?;
    app.wait_for("alpha=false beta=true")?;
    app.press("id:write")?;
    app.wait_for("value 2")?;
    app.press("id:refresh")?;
    app.wait_for("refreshing 2")?;
    app.press("id:write")?;
    app.wait_for("value 2")?;
    app.press("id:clear")?;
    app.wait_for("disabled")?;
    app.press("id:refresh")?;
    app.press("id:inspect")?;
    app.wait_for("alpha=false beta=false")?;
    assert!(app.shows("disabled"));
    Ok(())
}

#[component]
fn Detail() -> impl IntoElement {
    let cache = client();
    let visible = signal(true);
    let saved = stored(None::<Query<u32, ()>>);
    let result = signal(String::new());
    view()
        .child(when(
            move || visible.get() && cache.get().is_some(),
            move || {
                let c = cache.get().unwrap();
                c.set::<_, u32, ()>("detail", 7);
                let q = Query::from_handle(paused(&c, "detail"));
                assert_eq!(q.state().get().unwrap().data.as_deref(), Some(&7));
                saved.replace(Some(q));
                text(move || format!("detail {}", q.state().get().unwrap().data.unwrap()))
            },
        ))
        .child(action("hide", move || visible.set(false)))
        .child(action("check", move || {
            let q = saved.get().unwrap();
            assert_eq!(q.revalidate(), RevalidateOutcome::NoEntry);
            let c = cache.get().unwrap();
            let disposed = q.state().try_get().is_none();
            result.set(format!(
                "disposed={disposed} active={}",
                active(&c, "detail")
            ));
        }))
        .child(text(move || result.get()))
}

#[test]
fn unmount_unsubscribes_even_if_a_copy_survives() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Detail>())).unwrap();
    app.wait_for("detail 7")?;
    app.press("id:hide")?;
    app.press("id:check")?;
    app.wait_for("disposed=true active=false")
}

struct Title;
struct NonClone(String);
impl Resource for Title {
    type Data = NonClone;
    type ReadError = ();
    fn segments(&self) -> impl IntoSegments {
        "title"
    }
}

#[component]
fn Document() -> impl IntoElement {
    let cache = client();
    when(
        move || cache.get().is_some(),
        move || {
            let existing = cache.get().unwrap();
            let shared = Client::from(existing.clone());
            let title = existing.resource(Title);
            title.set(NonClone("first".to_owned()));
            let state = observe(title.observe(Default::default()));
            view()
                .child(text(move || {
                    state.with(|s| s.data.as_ref().unwrap().0.clone())
                }))
                .child(action("edit", move || {
                    shared
                        .get()
                        .unwrap()
                        .resource(Title)
                        .set(NonClone("edited".to_owned()));
                }))
        },
    )
}

#[test]
fn typed_observer_sees_writes_from_an_existing_client_without_clone_bounds() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<Document>())).unwrap();
    app.wait_for("first")?;
    app.press("id:edit")?;
    app.wait_for("edited")
}

#[component]
fn ReadOnly() -> impl IntoElement {
    let cache = client();
    let query = cache.query(|c| Some(c.observe::<_, u32, ()>("read-only", Default::default())));
    view()
        .child(text(move || {
            if query.state().get().is_some() {
                "ready"
            } else {
                "idle"
            }
        }))
        .child(action("refresh", move || {
            assert_eq!(query.revalidate(), RevalidateOutcome::NoFetcher);
        }))
}

#[test]
fn active_observer_without_loader_reports_no_fetcher() -> Result<(), String> {
    let mut app = Headless::start(EngineConfig::new(Root::of::<ReadOnly>())).unwrap();
    app.wait_for("ready")?;
    app.press("id:refresh")?;
    assert!(app.shows("ready"));
    Ok(())
}
