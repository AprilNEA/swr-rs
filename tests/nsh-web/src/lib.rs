//! Downstream NSH component exercised by the Chrome tests, not a library API.
use nsh_core::prelude::*;
use swr::{CancellationPolicy, QueryOptions, SwrClient, nsh};

// NSH also builds this crate natively to discover the root. On wasm neither
// the data nor the error can accidentally acquire a Send or Sync requirement.
#[cfg(target_arch = "wasm32")]
type Value = std::rc::Rc<String>;
#[cfg(not(target_arch = "wasm32"))]
type Value = std::sync::Arc<String>;

#[native_module("swr-test/native")]
fn native(registry: &mut Registry) {
    registry.register::<App>();
}

fn action(name: &'static str, run: impl Fn() + 'static) -> impl IntoElement {
    view().test_id(name).on_press(run).child(text(name))
}

fn url(path: &str) -> String {
    let Some(origin) = option_env!("SWR_TEST_ORIGIN") else {
        panic!("Start the loopback server with node tests/nsh-web/run.mjs");
    };
    let case = nsh_core::storage::Storage::get_item("case").expect("test case");
    format!("{origin}/{case}/{path}")
}

/// A verified session with two consumers of the same read-only query.
#[component]
pub fn App() -> impl IntoElement {
    let epoch = signal(0_u32);
    let session = signal("paused");
    let checked = signal(0_u32);
    let attempts = signal(0_u32);
    let finished = signal(0_u32);
    let cancel = signal(false);
    let first = signal(true);
    let second = signal(true);
    let status = signal(String::new());
    let resume = move || {
        if matches!(session.get(), "verifying" | "verified") {
            return;
        }
        let generation = epoch.get();
        session.set("verifying");
        spawn(async move {
            let ok = fetch(url(&format!("session/{generation}")))
                .await
                .is_ok_and(|r| r.ok());
            checked.update(|n| *n += 1);
            if epoch.get() == generation {
                session.set(if ok { "verified" } else { "denied" });
            }
        });
    };
    view()
        .flex_1()
        .child(text(move || session.get()))
        .child(text(move || format!("checks done {}", checked.get())))
        .child(text(move || {
            format!("loads {} done {}", attempts.get(), finished.get())
        }))
        .child(action("resume", resume))
        .child(action("pause", move || {
            epoch.update(|n| *n += 1);
            session.set("paused");
        }))
        .child(action("opt-in", move || cancel.set(true)))
        .child(action("unmount A", move || first.set(false)))
        .child(action("unmount B", move || second.set(false)))
        .child(action("release", move || {
            spawn(async move {
                assert!(fetch(url("release")).await.unwrap().ok());
            });
        }))
        .child(action("transport", move || {
            let step = if first.get() {
                "both"
            } else if second.get() {
                "one"
            } else {
                "none"
            };
            spawn(async move {
                let response = fetch(url(step)).await.unwrap();
                status.set(response.text());
            });
        }))
        .child(text(move || status.get()))
        .child(when(
            move || session.get() == "verified",
            move || {
                // An authenticated session, not its first view, owns both workers.
                let cache = if cancel.get() {
                    nsh::client_with(
                        SwrClient::builder()
                            .cancellation_policy(CancellationPolicy::CancelWhenUnused),
                    )
                } else {
                    nsh::client()
                };
                let key = signal("sites");
                let load = nsh::owner_fetcher(
                    move |path: &'static str| {
                        // Construction AND polling after an external wake require NSH.
                        assert_eq!(session.get(), "verified");
                        attempts.update(|n| *n += 1);
                        let request = fetch(url(path));
                        async move {
                            let response = request.await.map_err(|e| Value::from(e.to_string()))?;
                            finished.update(|n| *n += 1);
                            if response.ok() {
                                Ok(Value::from(response.text()))
                            } else {
                                Err(Value::from(format!("HTTP {}", response.status())))
                            }
                        }
                    },
                    || Value::from("closed".to_owned()),
                );
                let panel = move |name: &'static str, mounted: Signal<bool>| {
                    let load = load.clone();
                    when(mounted, move || {
                        let load = load.clone();
                        let query = cache.query(move |client| {
                            let options = QueryOptions {
                                revalidate_on_focus: false,
                                revalidate_on_online: false,
                                refresh_interval: None,
                                ..Default::default()
                            };
                            Some(client.subscribe(key.get(), load.clone(), options))
                        });
                        view()
                            .child(text(move || {
                                let Some(s) = query.state().get() else {
                                    return format!("{name} idle");
                                };
                                let data = s.data.as_ref().map_or("loading", |v| v.as_str());
                                match s.error {
                                    Some(e) => format!("{name} {data} {e}"),
                                    None => format!("{name} {data}"),
                                }
                            }))
                            .child(action(name, move || {
                                query.revalidate();
                            }))
                    })
                };
                view()
                    .child(action("switch", move || key.set("other")))
                    .child(panel("A", first))
                    .child(panel("B", second))
            },
        ))
}
