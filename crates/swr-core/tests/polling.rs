//! Polling liveness through the public API, without wall-clock sleeps.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{Instant, QueryOptions, Runtime, RuntimeFuture, SwrClient};
use tokio::sync::Semaphore;

mod common;

fn options(interval: Option<Duration>) -> QueryOptions {
    QueryOptions {
        refresh_interval: interval,
        ..QueryOptions::immutable()
    }
}

fn loader(
    calls: &Arc<AtomicU32>,
) -> impl Fn(&'static str) -> std::future::Ready<Result<u32, String>> + use<> {
    let calls = calls.clone();
    move |_| std::future::ready(Ok(calls.fetch_add(1, Ordering::SeqCst) + 1))
}

async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

async fn advance(duration: Duration) {
    tokio::time::advance(duration).await;
    settle().await;
}

fn seed(client: &SwrClient) {
    client.set::<_, u32, String>("poll", 0);
}

#[derive(Default)]
struct PausedExecutor {
    running: AtomicBool,
    spawns: AtomicU32,
}

impl Runtime for PausedExecutor {
    fn now(&self) -> Instant {
        common::TestRuntime.now()
    }

    fn spawn(&self, task: RuntimeFuture) {
        self.spawns.fetch_add(1, Ordering::Relaxed);
        if self.running.load(Ordering::Relaxed) {
            common::TestRuntime.spawn(task);
        }
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        common::TestRuntime.sleep_until(at)
    }
}

#[tokio::test(start_paused = true)]
async fn lost_refresh_recovers_on_a_command_without_drift_or_recursive_spawn() {
    for overdue in [false, true] {
        let runtime = Arc::new(PausedExecutor::default());
        let client = SwrClient::new(runtime.clone());
        let _pin = client.observe::<_, u32, String>("poll", options(None));
        seed(&client);
        let calls = Arc::new(AtomicU32::new(0));
        let every_second = || options(Some(Duration::from_secs(1)));
        let _resident = client.subscribe("poll", loader(&calls), every_second());
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 1);
        advance(Duration::from_millis(500)).await;
        assert_eq!(client.stats().subscribers, 2);
        assert!(client.peek::<_, u32, String>("poll").is_some());
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 1);
        // A command for a different key must also retry, even without a new poller.
        client.invalidate("absent");
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 2);
        if overdue {
            advance(Duration::from_secs(10)).await;
        }
        runtime.running.store(true, Ordering::Relaxed);
        let _peer = client.subscribe("poll", loader(&calls), every_second());
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 3);
        settle().await;
        if !overdue {
            advance(Duration::from_millis(490)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            advance(Duration::from_millis(20)).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        advance(Duration::from_secs(1)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn rejecting_every_timer_has_bounded_retries_and_recovers_all_keys() {
    let runtime = Arc::new(PausedExecutor::default());
    let client = SwrClient::new(runtime.clone());
    let poll = options(Some(Duration::from_secs(1)));
    let _observers: Vec<_> = (0..256_u32)
        .map(|i| client.observe::<_, u32, String>((i,), poll.clone()))
        .collect();
    let before = runtime.spawns.load(Ordering::Relaxed);
    client.invalidate("unrelated");
    let after = runtime.spawns.load(Ordering::Relaxed);
    assert!(
        (1..=32).contains(&(after - before)),
        "retried {} of 256",
        after - before
    );

    runtime.running.store(true, Ordering::Relaxed);
    for _ in 0..256 {
        client.invalidate("unrelated");
    }
    assert_eq!(runtime.spawns.load(Ordering::Relaxed) - after, 256);
    settle().await;
    advance(Duration::from_millis(1010)).await;
    // Observers have no loader: each tick must schedule just the next timer.
    assert_eq!(runtime.spawns.load(Ordering::Relaxed) - after, 512);
}

/// Each kind of transient subscriber must preserve a resident poller's progress.
#[tokio::test(start_paused = true)]
async fn resident_poller_survives_each_kind_of_subscription_churn() {
    for transient in [None, Some(1000), Some(2000), Some(50)] {
        let client = common::client();
        seed(&client);
        let calls = Arc::new(AtomicU32::new(0));
        let resident = client.subscribe(
            "poll",
            loader(&calls),
            options(Some(Duration::from_secs(1))),
        );
        settle().await;
        for _ in 0..40 {
            let temporary = client
                .observe::<_, u32, String>("poll", options(transient.map(Duration::from_millis)));
            drop(temporary);
            advance(Duration::from_millis(100)).await;
        }
        assert!(
            calls.load(Ordering::SeqCst) >= 4,
            "churn mode {transient:?} starved polling"
        );
        drop(resident);
        let stopped = calls.load(Ordering::SeqCst);
        advance(Duration::from_secs(3)).await;
        assert_eq!(calls.load(Ordering::SeqCst), stopped);
    }
}

/// Seeded random interleavings exercise competing observer lifetimes.
#[tokio::test(start_paused = true)]
async fn randomized_observers_cannot_starve_a_resident_poller() {
    for seed_value in [1_u64, 17, 0xdead_beef] {
        let client = common::client();
        seed(&client);
        let calls = Arc::new(AtomicU32::new(0));
        let resident = client.subscribe(
            "poll",
            loader(&calls),
            options(Some(Duration::from_secs(1))),
        );
        let mut observers = Vec::new();
        let mut random = seed_value;
        settle().await;
        for step in 0..100 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let interval = match random % 5 {
                0 => None,
                1 => Some(Duration::ZERO),
                2 => Some(Duration::from_millis(50)),
                3 => Some(Duration::from_secs(1)),
                _ => Some(Duration::from_secs(3)),
            };
            observers.push(client.observe::<_, u32, String>("poll", options(interval)));
            if observers.len() > 3 || random & 8 != 0 {
                drop(observers.remove((random as usize) % observers.len()));
            }
            // Fleeting faster observers leave before the executor gets a turn.
            if random & 16 != 0 {
                observers.clear();
            }
            advance(Duration::from_millis(100)).await;
            if step % 10 == 9 {
                assert!(
                    calls.load(Ordering::SeqCst) >= (step + 1) / 10,
                    "seed {seed_value}, step {step}"
                );
            }
        }
        drop((observers, resident));
        let stopped = calls.load(Ordering::SeqCst);
        advance(Duration::from_secs(3)).await;
        assert_eq!(calls.load(Ordering::SeqCst), stopped);
    }
}

/// Zero and an overflowing deadline do not schedule polling.
#[tokio::test(start_paused = true)]
async fn disabled_and_unrepresentable_intervals_can_be_replaced_by_a_finite_poller() {
    let client = common::client();
    seed(&client);
    let calls = Arc::new(AtomicU32::new(0));
    let zero = client.subscribe("poll", loader(&calls), options(Some(Duration::ZERO)));
    let huge = client.observe::<_, u32, String>("poll", options(Some(Duration::MAX)));
    settle().await;
    advance(Duration::from_secs(100)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let finite = client.observe::<_, u32, String>("poll", options(Some(Duration::from_secs(1))));
    settle().await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "overdue shortening triggers once"
    );
    advance(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    drop(finite);
    advance(Duration::from_secs(10)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    drop((zero, huge));
}

/// A delayed wake skips missed periods rather than replaying them.
#[tokio::test(start_paused = true)]
async fn delayed_wake_does_not_generate_a_catch_up_storm() {
    let client = common::client();
    seed(&client);
    let calls = Arc::new(AtomicU32::new(0));
    let _resident = client.subscribe(
        "poll",
        loader(&calls),
        options(Some(Duration::from_secs(1))),
    );
    settle().await;
    advance(Duration::from_secs(30)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    advance(Duration::from_millis(999)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    advance(Duration::from_millis(2)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// Success and failure both restart polling from the accepted completion.
#[tokio::test(start_paused = true)]
async fn busy_fetch_does_not_overlap_and_completion_restarts_the_interval() {
    for fail in [false, true] {
        let client = common::client();
        let calls = Arc::new(AtomicU32::new(0));
        let gate = Arc::new(Semaphore::new(0));
        let fetch_calls = calls.clone();
        let fetch_gate = gate.clone();
        let resident = client.subscribe(
            "poll",
            move |_| {
                let calls = fetch_calls.clone();
                let gate = fetch_gate.clone();
                async move {
                    let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if call == 1 {
                        gate.acquire().await.unwrap().forget();
                    }
                    if fail {
                        Err("failed".to_owned())
                    } else {
                        Ok(call)
                    }
                }
            },
            options(Some(Duration::from_secs(1))),
        );
        settle().await;
        for _ in 0..3 {
            advance(Duration::from_secs(1)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(resident.snapshot().is_validating);
        }
        advance(Duration::from_millis(250)).await;
        gate.add_permits(1);
        settle().await;
        assert!(!resident.snapshot().is_validating);
        assert_eq!(resident.snapshot().error.is_some(), fail);
        advance(Duration::from_millis(999)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        advance(Duration::from_millis(2)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
