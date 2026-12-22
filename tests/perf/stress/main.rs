//! Resource assertions use the public API only. Environment variables scale
//! short CI cases into bounded, opt-in long runs without changing workloads.

mod capacity;
mod clock;
mod live;
mod runtime;

use std::sync::Arc;
use std::time::{Duration, Instant};

use runtime::Meter;
use swr_core::{QueryOptions, ReadPolicy, SwrClient};

fn size(name: &str, default: u64, max: u64) -> u64 {
    let value = std::env::var(name).map_or(default, |v| v.parse().expect("expected an integer"));
    assert!((1..=max).contains(&value), "{name} must be in 1..={max}");
    value
}

fn paused() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .start_paused(true)
        .enable_time()
        .build()
        .unwrap()
}

#[test]
fn prefix_invalidation() {
    paused().block_on(capacity::prefixes(size("SWR_KEYS", 2_000, 500_000)));
}

#[test]
fn idle_reclamation() {
    paused().block_on(capacity::idle(size("SWR_KEYS", 2_000, 500_000), false));
}

#[test]
#[ignore = "candidate-only shared GC contract; run explicitly, not on 0.3.1"]
fn candidate_shared_gc() {
    paused().block_on(async {
        let n = size("SWR_KEYS", 2_000, 500_000);
        capacity::shared_gc_deadlines(n).await;
        capacity::idle(n, true).await;
    });
}

#[test]
fn virtual_days() {
    paused().block_on(async {
        let meter = Arc::new(Meter::default());
        let client = meter.client();
        clock::days(&client, size("SWR_DAYS", 1, 365)).await;
        meter.drained().await;
    });
}

#[test]
fn wall_clock() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let meter = Arc::new(Meter::default());
            let client = meter.client();
            let weak = client.downgrade();
            live::run(&client, &meter, size("SWR_SECONDS", 2, 86_400)).await;
            drop(client);
            assert!(weak.upgrade().is_none());
        });
}

type Item = (u64, Arc<()>);

async fn family(client: &SwrClient, meter: &Meter, n: u64) {
    let payload = Arc::new(());
    for i in 0..n {
        client.set::<_, _, ()>(("family", i), (i, payload.clone()));
    }
    client.set::<_, _, ()>(("family-extra", 0_u64), (n, payload.clone()));
    assert_eq!(Arc::strong_count(&payload), n as usize + 2);
    let start = Instant::now();
    client.invalidate("family");
    let elapsed = start.elapsed();
    for i in 0..n {
        let state = client.peek::<_, Item, ()>(("family", i)).unwrap();
        assert_eq!(state.data.unwrap().0, i);
        assert!(!state.is_validating);
    }
    // Sample the first, middle and last invalidated entries. The similar
    // prefix must still be fresh, even with a loader that would fail.
    for i in [0, n / 2, n - 1] {
        let fresh = client
            .fetch(
                ("family", i),
                move |_| async move { Ok::<_, ()>((i + n, Arc::new(()))) },
                ReadPolicy::EnsureFresh,
            )
            .await
            .unwrap();
        assert_eq!(fresh.0, i + n);
    }
    let untouched = client
        .fetch(
            ("family-extra", 0_u64),
            |_| async { Err::<Item, _>(()) },
            ReadPolicy::EnsureFresh,
        )
        .await
        .unwrap();
    assert_eq!(untouched.0, n);
    drop(untouched);
    tokio::time::advance(Duration::from_secs(1)).await;
    meter.drained().await;
    for i in 0..n {
        assert!(client.peek::<_, Item, ()>(("family", i)).is_none());
    }
    assert!(
        client
            .peek::<_, Item, ()>(("family-extra", 0_u64))
            .is_none()
    );
    assert_eq!(Arc::strong_count(&payload), 1);
    println!(
        "keys={n} invalidate_ns={} retained_payloads=0",
        elapsed.as_nanos()
    );
}

#[test]
fn high_cardinality() {
    paused().block_on(async {
        let meter = Arc::new(Meter::default());
        let client = meter.client();
        let weak = client.downgrade();
        family(&client, &meter, size("SWR_KEYS", 2_000, 500_000)).await;
        let options = QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..client.default_options().clone()
        };
        let before = meter.spawned();
        client.set::<_, _, ()>("churn", 1_u64);
        let keep = client.observe::<_, u64, ()>("churn", options.clone());
        for _ in 0..10_000 {
            let handle = client.observe::<_, u64, ()>("churn", options.clone());
            assert_eq!(*handle.snapshot().data.unwrap(), 1);
        }
        let scheduled = meter.spawned() - before;
        assert!(
            scheduled <= 2,
            "equal intervals rescheduled {scheduled} tasks"
        );
        println!("mounts=10000 scheduled_before_yield={scheduled}");
        drop(keep);
        meter.drained().await;
        assert!(client.peek::<_, u64, ()>("churn").is_none());
        drop(client);
        assert!(weak.upgrade().is_none());
    });
}
