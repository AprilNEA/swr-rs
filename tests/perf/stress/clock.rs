//! Run on a paused current-thread Tokio runtime with the shared test client.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use swr_core::{QueryOptions, SwrClient};

struct Cancelled(Arc<AtomicU64>);

impl Drop for Cancelled {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

// Keep the executor runnable: waiting on a timer here could auto-advance time.
async fn until(mut ready: impl FnMut() -> bool) {
    for _ in 0..128 {
        tokio::task::yield_now().await;
        if ready() {
            return;
        }
    }
    assert!(ready(), "SWR work did not settle in 128 turns");
}

pub(super) async fn days(client: &SwrClient, days: u64) {
    assert!(days > 0);
    let hours = days.checked_mul(24).expect("day count overflow");
    let start = tokio::time::Instant::now();
    let polls = Arc::new(AtomicU64::new(0));
    let failures = Arc::new(AtomicU64::new(0));
    let began = Arc::new(AtomicU64::new(0));
    let cancelled = Arc::new(AtomicU64::new(0));
    let options = client.default_options().clone();
    let polling = QueryOptions {
        refresh_interval: Some(Duration::from_secs(3_600)),
        ..options.clone()
    };
    let calls = polls.clone();
    let errors = failures.clone();
    let resident = client.subscribe(
        "clock:resident",
        move |_| {
            let n = calls.fetch_add(1, SeqCst) + 1;
            let errors = errors.clone();
            async move {
                if n % 6 == 3 {
                    errors.fetch_add(1, SeqCst);
                    Err(())
                } else {
                    Ok(n)
                }
            }
        },
        polling,
    );
    until(|| !resident.snapshot().is_validating).await;
    assert_eq!(*resident.snapshot().data.unwrap(), 1);
    let mut recoveries = 0_u64;
    let mut cancellations = 0_u64;
    for hour in 0..hours {
        let observer = client.observe::<_, u64, ()>("clock:resident", options.clone());
        assert_eq!(observer.snapshot().data, resident.snapshot().data);
        drop(observer);
        if hour % 6 == 0 {
            let starts = began.clone();
            let drops = cancelled.clone();
            let transient = client.subscribe(
                "clock:cancel",
                move |_| {
                    let starts = starts.clone();
                    let drops = drops.clone();
                    async move {
                        let _guard = Cancelled(drops);
                        starts.fetch_add(1, SeqCst);
                        std::future::pending::<Result<u64, ()>>().await
                    }
                },
                options.clone(),
            );
            cancellations += 1;
            until(|| began.load(SeqCst) == cancellations).await;
            assert!(transient.snapshot().is_loading);
            drop(transient);
            until(|| cancelled.load(SeqCst) == cancellations).await;
        }
        let was_failed = resident.snapshot().error.is_some();
        tokio::time::advance(Duration::from_secs(3_600)).await;
        let expected = hour + 2;
        until(|| polls.load(SeqCst) >= expected && !resident.snapshot().is_validating).await;
        assert_eq!(polls.load(SeqCst), expected, "poll count at hour {hour}");
        let state = resident.snapshot();
        let failed = expected % 6 == 3;
        assert_eq!(state.error.is_some(), failed, "error state at hour {hour}");
        assert_eq!(
            *state.data.unwrap(),
            if failed { expected - 1 } else { expected }
        );
        recoveries += u64::from(was_failed && !failed);
        assert!(client.peek::<_, u64, ()>("clock:cancel").is_none());
        assert!(client.peek::<_, u64, ()>("clock:resident").is_some());
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_secs((hour + 1) * 3_600)
        );
    }
    let elapsed_days = (tokio::time::Instant::now() - start).as_secs() / 86_400;
    assert_eq!(elapsed_days, days);
    assert_eq!(failures.load(SeqCst), days * 4);
    assert_eq!(recoveries, failures.load(SeqCst));
    drop(resident);
    let final_polls = polls.load(SeqCst);
    tokio::time::advance(Duration::from_millis(101)).await;
    until(|| client.peek::<_, u64, ()>("clock:resident").is_none()).await;
    tokio::time::advance(Duration::from_secs(7_200)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(client.peek::<_, u64, ()>("clock:resident").is_none());
    assert!(client.peek::<_, u64, ()>("clock:cancel").is_none());
    assert_eq!(
        polls.load(SeqCst),
        final_polls,
        "polling survived unsubscription"
    );
    assert_eq!(began.load(SeqCst), cancellations);
    assert_eq!(cancelled.load(SeqCst), cancellations);
    println!(
        "days={elapsed_days} polls={final_polls} failures={} recoveries={recoveries} cancellations={cancellations} retained_keys=0",
        failures.load(SeqCst)
    );
}
