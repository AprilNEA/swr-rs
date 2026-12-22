//! Real browser lifecycle regressions; probes delegate to native DOM APIs.

use std::sync::Arc;
use std::time::Duration;

use swr_core::{QueryOptions, SwrClient};
use swr_runtime_web::{WebEventSource, WebRuntime};
use wasm_bindgen::prelude::*;
use wasm_bindgen_test::wasm_bindgen_test;

#[wasm_bindgen(inline_js = "
let probe;
export function installLifecycleProbe() {
    if (probe) throw new Error('lifecycle probe already installed');
    const proto = EventTarget.prototype;
    const saved = {
        set: globalThis.setTimeout, clear: globalThis.clearTimeout,
        add: proto.addEventListener, remove: proto.removeEventListener,
        timers: new Set(), listeners: [], started: 0, cleared: 0
    };
    probe = saved;
    globalThis.setTimeout = function(callback, delay, ...args) {
        let id;
        id = saved.set.call(globalThis, (...values) => {
            saved.timers.delete(id);
            callback(...values);
        }, delay, ...args);
        // Track only production long waits, not test-runner watchdogs.
        if (delay >= 86400000) {
            saved.timers.add(id);
            saved.started++;
        }
        return id;
    };
    globalThis.clearTimeout = function(id) {
        if (saved.timers.delete(id)) saved.cleared++;
        return saved.clear.call(globalThis, id);
    };
    proto.addEventListener = function(type, callback, options) {
        if ((this === window && (type === 'focus' || type === 'online')) ||
            (this === document && type === 'visibilitychange')) {
            saved.listeners.push({target: this, type, callback});
        }
        return saved.add.call(this, type, callback, options);
    };
    proto.removeEventListener = function(type, callback, options) {
        saved.listeners = saved.listeners.filter(item =>
            !(item.target === this && item.type === type && item.callback === callback));
        return saved.remove.call(this, type, callback, options);
    };
}
export function restoreLifecycleProbe() {
    const saved = probe;
    globalThis.setTimeout = saved.set;
    globalThis.clearTimeout = saved.clear;
    EventTarget.prototype.addEventListener = saved.add;
    EventTarget.prototype.removeEventListener = saved.remove;
    // Clean up leftovers after recording observations, before Rust assertions.
    for (const id of saved.timers) saved.clear.call(globalThis, id);
    probe = undefined;
}
export function lifecycleTimerCount() { return probe.timers.size; }
export function lifecycleStarted() { return probe.started; }
export function lifecycleCleared() { return probe.cleared; }
export function lifecycleListenerCount() { return probe.listeners.length; }
")]
extern "C" {
    #[wasm_bindgen(js_name = installLifecycleProbe)]
    fn install_probe();
    #[wasm_bindgen(js_name = restoreLifecycleProbe)]
    fn restore_probe();
    #[wasm_bindgen(js_name = lifecycleTimerCount)]
    fn timer_count() -> u32;
    #[wasm_bindgen(js_name = lifecycleStarted)]
    fn started() -> u32;
    #[wasm_bindgen(js_name = lifecycleCleared)]
    fn cleared() -> u32;
    #[wasm_bindgen(js_name = lifecycleListenerCount)]
    fn listener_count() -> u32;
}

struct Probe;

impl Probe {
    fn install() -> Self {
        install_probe();
        Self
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        restore_probe();
    }
}

const MONTH: Duration = Duration::from_secs(30 * 86_400);

fn options() -> QueryOptions {
    QueryOptions {
        gc_time: MONTH,
        ..QueryOptions::default()
    }
}

fn client() -> SwrClient {
    SwrClient::builder()
        .default_options(options())
        .build(Arc::new(WebRuntime))
}

async fn drain_microtasks() {
    // A native short timeout runs after the queued spawn_local microtasks.
    // Repeated turns also drain cancellation wakes scheduled by those tasks.
    for _ in 0..3 {
        gloo_timers::future::sleep(Duration::from_millis(1)).await;
    }
}

#[wasm_bindgen_test]
fn nested_event_source_destruction_releases_shared_listeners() {
    // This synchronous test cannot interleave with other event-loop work.
    let probe = Probe::install();
    let a = client();
    let b = client();
    let weak_a = a.downgrade();
    let weak_b = b.downgrade();
    let source_a = WebEventSource::attach(&a);
    let source_b = WebEventSource::attach(&b);
    let shared_listeners = listener_count();
    a.set::<_, WebEventSource, ()>("nested", source_b);
    drop(b);
    drop(a);
    let a_retained = weak_a.upgrade().is_some();
    let b_retained = weak_b.upgrade().is_some();

    // A's cached source is B's final owner: dropping A re-enters Registry.
    drop(source_a);
    let a_released = weak_a.upgrade().is_none();
    let b_released = weak_b.upgrade().is_none();
    let nested_listeners = listener_count();

    // The registry remains usable after nested teardown.
    let c = client();
    let source_c = WebEventSource::attach(&c);
    let reused_listeners = listener_count();
    drop(source_c);
    let final_listeners = listener_count();
    drop(probe);
    assert_eq!(shared_listeners, 3, "attachments share one listener set");
    assert!(a_retained && b_retained, "sources retain both connections");
    assert!(a_released && b_released, "nested connections released");
    assert_eq!(nested_listeners, 0, "last nested source removes listeners");
    assert_eq!(reused_listeners, 3, "registry remains usable");
    assert_eq!(final_listeners, 0);
}

#[wasm_bindgen_test]
async fn real_long_gc_and_polling_cancel_after_last_owner_drops() {
    // Let timers from earlier tests finish before installing global probes.
    gloo_timers::future::sleep(Duration::from_millis(120)).await;
    let probe = Probe::install();
    let client = client();
    let weak = client.downgrade();
    let source = WebEventSource::attach(&client);
    client.set::<_, u32, ()>("gc", 7);
    let mut handle = client.subscribe(
        "poll",
        |_key: &'static str| async { Ok::<u32, ()>(9) },
        QueryOptions {
            refresh_interval: Some(MONTH),
            ..options()
        },
    );
    while handle.snapshot().is_validating {
        handle.changed().await.expect("live subscription");
    }
    drain_microtasks().await;
    let initial_started = started();
    let initial_timers = timer_count();
    let initial_listeners = listener_count();

    drop(handle);
    drain_microtasks().await;
    let polling_cleared = cleared();
    drop(client);
    let retained = weak.upgrade().is_some();
    drop(source);
    let released = weak.upgrade().is_none();
    drain_microtasks().await;
    let remaining = timer_count();
    let total_cleared = cleared();
    let total_started = started();
    let remaining_listeners = listener_count();
    // Record production cleanup before the probe's fallback cleanup, and
    // restore all global APIs before any assertion can fail.
    drop(probe);
    assert!(
        initial_started >= 2,
        "real spawn_local starts GC and polling"
    );
    assert!(initial_timers >= 2, "native long timers remain pending");
    assert_eq!(initial_listeners, 3);
    assert!(polling_cleared >= 1, "unsubscribing cancels polling");
    assert!(retained, "event source still owns its connection");
    assert!(released, "maintenance tasks do not retain the client");
    assert_eq!(remaining, 0, "production teardown cancels every long wait");
    assert_eq!(total_cleared, total_started, "all long timeouts cleared");
    assert_eq!(remaining_listeners, 0, "all DOM connections detached");
}
