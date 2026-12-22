//! Deterministic timer regressions shared by the Node and browser smoke suite.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use swr_core::{Instant, QueryOptions, ReadPolicy, Runtime, RuntimeFuture, SwrClient};
use swr_runtime_web::WebRuntime;
use wasm_bindgen::prelude::*;
use wasm_bindgen_test::wasm_bindgen_test;

// All tests using this clock are synchronous, so no other event-loop work can
// observe the overrides. No native timeout is created, even for a 30-day wait.
#[wasm_bindgen(inline_js = "
let saved;
let now;
let nextId;
let timers;
export function installTimerClock() {
    if (saved) throw new Error('timer clock already installed');
    saved = {
        setTimeout: globalThis.setTimeout,
        clearTimeout: globalThis.clearTimeout,
        now: Object.getOwnPropertyDescriptor(globalThis.performance, 'now')
    };
    now = 1000;
    nextId = 1;
    timers = new Map();
    Object.defineProperty(globalThis.performance, 'now', {
        configurable: true, value: () => now
    });
    globalThis.setTimeout = (callback, delay) => {
        const id = nextId++;
        // Match the platform's signed 32-bit conversion, so the old 30-day
        // implementation fires immediately in the GC/polling regression.
        const effectiveDelay = Math.max(0, delay | 0);
        timers.set(id, { callback, delay, due: now + effectiveDelay });
        return id;
    };
    globalThis.clearTimeout = id => timers.delete(id);
}
export function restoreTimerClock() {
    globalThis.setTimeout = saved.setTimeout;
    globalThis.clearTimeout = saved.clearTimeout;
    if (saved.now) Object.defineProperty(globalThis.performance, 'now', saved.now);
    else delete globalThis.performance.now;
    timers.clear();
    saved = undefined;
}
export function timerDelay() {
    if (timers.size !== 1) throw new Error('expected exactly one timeout');
    return timers.values().next().value.delay;
}
export function timerCount() { return timers.size; }
export function advanceTimerClock(millis) {
    now += millis;
    for (const [id, timer] of [...timers]) {
        if (timer.due <= now) {
            timers.delete(id);
            timer.callback();
        }
    }
}
export function fireTimerEarly(millis) {
    now += millis;
    if (timers.size !== 1) throw new Error('expected exactly one timeout');
    const [id, timer] = timers.entries().next().value;
    timers.delete(id);
    timer.callback();
}
")]
extern "C" {
    #[wasm_bindgen(js_name = installTimerClock)]
    fn install_timer_clock();
    #[wasm_bindgen(js_name = restoreTimerClock)]
    fn restore_timer_clock();
    #[wasm_bindgen(js_name = timerDelay)]
    fn timer_delay() -> u32;
    #[wasm_bindgen(js_name = timerCount)]
    fn timer_count() -> u32;
    #[wasm_bindgen(js_name = advanceTimerClock)]
    fn advance_timer_clock(millis: f64);
    #[wasm_bindgen(js_name = fireTimerEarly)]
    fn fire_timer_early(millis: f64);
}

struct TimerClock;

impl TimerClock {
    fn install() -> Self {
        install_timer_clock();
        Self
    }
}

impl Drop for TimerClock {
    fn drop(&mut self) {
        restore_timer_clock();
    }
}

fn poll_once<F: Future + ?Sized>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

const MAX_DELAY: u32 = i32::MAX as u32;
const MONTH: Duration = Duration::from_secs(30 * 86_400);

#[wasm_bindgen_test]
fn long_waits_use_bounded_chunks_and_cancel_on_drop() {
    let _clock = TimerClock::install();
    for duration in [
        Duration::from_millis(u64::from(MAX_DELAY)),
        Duration::from_millis(u64::from(MAX_DELAY) + 1),
        MONTH,
        Duration::from_millis(u64::from(u32::MAX) + 1),
        Duration::from_secs(u64::MAX / 2),
    ] {
        // The last deadline exercises clamping before narrowing to u32.
        let deadline = WebRuntime.now() + duration;
        let mut sleep = WebRuntime.sleep_until(deadline);
        assert_eq!(timer_count(), 0, "construction must remain lazy");
        assert!(poll_once(sleep.as_mut()).is_pending());
        assert_eq!(timer_delay(), MAX_DELAY);
        drop(sleep);
        assert_eq!(timer_count(), 0, "dropping the wait cancels its timeout");
    }
}

#[wasm_bindgen_test]
fn long_wait_rechecks_the_deadline_between_chunks() {
    let _clock = TimerClock::install();
    let duration = Duration::from_millis(u64::from(MAX_DELAY) * 2) + Duration::from_micros(1_500);
    let deadline = WebRuntime.now() + duration;
    let mut sleep = WebRuntime.sleep_until(deadline);
    assert!(poll_once(sleep.as_mut()).is_pending());
    assert_eq!(timer_delay(), MAX_DELAY);
    advance_timer_clock(f64::from(MAX_DELAY));
    assert!(poll_once(sleep.as_mut()).is_pending());
    assert_eq!(timer_delay(), MAX_DELAY);
    advance_timer_clock(f64::from(MAX_DELAY));
    assert!(poll_once(sleep.as_mut()).is_pending());
    assert_eq!(timer_delay(), 2, "fractional milliseconds round up");
    advance_timer_clock(1.0);
    assert!(poll_once(sleep.as_mut()).is_pending());
    advance_timer_clock(1.0);
    assert!(poll_once(sleep.as_mut()).is_ready());
    assert!(WebRuntime.now() >= deadline);
    assert_eq!(timer_count(), 0);
}

#[wasm_bindgen_test]
fn early_callbacks_and_late_polling_respect_the_deadline() {
    let _clock = TimerClock::install();
    let deadline = WebRuntime.now() + Duration::from_micros(2_500);
    let mut sleep = WebRuntime.sleep_until(deadline);
    advance_timer_clock(1.0);
    assert!(poll_once(sleep.as_mut()).is_pending());
    assert_eq!(timer_delay(), 2, "delay is computed when first polled");
    fire_timer_early(1.0);
    assert!(poll_once(sleep.as_mut()).is_pending());
    assert_eq!(timer_delay(), 1, "an early callback cannot finish the wait");
    advance_timer_clock(1.0);
    assert!(poll_once(sleep.as_mut()).is_ready());
    assert!(WebRuntime.now() >= deadline);
}

#[wasm_bindgen_test]
fn expired_deadlines_yield_and_suspended_timers_finish() {
    let _clock = TimerClock::install();
    for deadline in [
        WebRuntime.now(),
        WebRuntime.now() - Duration::from_millis(1),
    ] {
        let mut sleep = WebRuntime.sleep_until(deadline);
        assert!(poll_once(sleep.as_mut()).is_pending());
        assert_eq!(
            timer_delay(),
            0,
            "expired waits still yield to the event loop"
        );
        advance_timer_clock(0.0);
        assert!(poll_once(sleep.as_mut()).is_ready());
    }
    let mut sleep = WebRuntime.sleep_until(WebRuntime.now() + MONTH);
    assert!(poll_once(sleep.as_mut()).is_pending());
    advance_timer_clock(MONTH.as_millis() as f64 + 1.0);
    assert!(poll_once(sleep.as_mut()).is_ready());
    assert_eq!(timer_count(), 0, "a late wake needs no further chunk");
}

// Keep spawned tasks test-owned so teardown drops all outstanding Rust futures,
// rather than leaving a detached 30-day GC task alive in Node or Chrome.
#[derive(Clone, Default)]
struct OwnedRuntime {
    tasks: Rc<RefCell<Vec<RuntimeFuture>>>,
}

impl Runtime for OwnedRuntime {
    fn now(&self) -> Instant {
        WebRuntime.now()
    }

    fn spawn(&self, future: RuntimeFuture) {
        self.tasks.borrow_mut().push(future);
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        WebRuntime.sleep_until(at)
    }
}

impl OwnedRuntime {
    fn pump(&self) {
        let mut pending = Vec::new();
        for _ in 0..100 {
            let tasks = std::mem::take(&mut *self.tasks.borrow_mut());
            if tasks.is_empty() {
                self.tasks.borrow_mut().extend(pending);
                return;
            }
            for mut task in tasks {
                if poll_once(task.as_mut()).is_pending() {
                    pending.push(task);
                }
            }
        }
        panic!("unexpected unbounded chain of spawned tasks");
    }
}

#[wasm_bindgen_test]
fn thirty_day_gc_and_polling_do_not_fire_early() {
    let _clock = TimerClock::install();
    let runtime = OwnedRuntime::default();
    // The builder requires Arc, but wasm runtimes may own non-Send local tasks.
    #[allow(clippy::arc_with_non_send_sync)]
    let client_runtime = Arc::new(runtime.clone());
    let client = SwrClient::builder()
        .default_options(QueryOptions {
            gc_time: MONTH,
            ..QueryOptions::default()
        })
        .build(client_runtime);
    let mut fetch = Box::pin(client.fetch(
        "gc",
        |_key: &'static str| async { Ok::<u32, ()>(7) },
        ReadPolicy::EnsureFresh,
    ));
    assert!(poll_once(fetch.as_mut()).is_pending());
    runtime.pump();
    assert!(matches!(poll_once(fetch.as_mut()), Poll::Ready(Ok(_))));
    drop(fetch);

    let calls = Rc::new(Cell::new(0));
    let counter = Rc::clone(&calls);
    let handle = client.subscribe(
        "poll",
        move |_key: &'static str| {
            counter.set(counter.get() + 1);
            async { Ok::<u32, ()>(7) }
        },
        QueryOptions {
            gc_time: Duration::from_millis(50),
            refresh_interval: Some(MONTH),
            ..QueryOptions::default()
        },
    );
    runtime.pump();
    assert_eq!(calls.get(), 1);
    advance_timer_clock(75.0);
    runtime.pump();
    assert!(client.peek::<_, u32, ()>("gc").is_some());
    assert_eq!(
        calls.get(),
        1,
        "30-day polling must not become a fetch storm"
    );
    drop(handle);
    drop(client);
    runtime.tasks.borrow_mut().clear();
    assert_eq!(timer_count(), 0, "test teardown cancels all long timers");
}
