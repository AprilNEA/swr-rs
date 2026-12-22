//! Portable public-API workloads; use the identical sources on both releases.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use swr_core::{ReadPolicy, SwrClient};

use super::runtime::Meter;

#[derive(Default)]
struct Reads {
    count: u64,
    max: Duration,
    valid: bool,
}

// RAII also stops and joins the reader if the measuring thread panics. The
// reader has no runtime, loader, timer, barrier, or lock held across a handshake.
struct Reader {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<Reads>>,
}

impl Reader {
    fn start(client: SwrClient) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let quitting = stop.clone();
        let (ready, started) = mpsc::sync_channel(1);
        let thread = thread::spawn(move || {
            let mut reads = Reads {
                valid: true,
                ..Reads::default()
            };
            loop {
                let start = Instant::now();
                let state = client.peek::<_, u64, ()>(("hot", 0_u64));
                reads.max = reads.max.max(start.elapsed());
                reads.count += 1;
                reads.valid &= state.is_some_and(|state| {
                    state.data.is_some_and(|data| *data == 7) && !state.is_validating
                });
                if reads.count == 1 && ready.send(()).is_err() {
                    break;
                }
                if quitting.load(SeqCst) {
                    break;
                }
            }
            reads
        });
        let reader = Self {
            stop,
            thread: Some(thread),
        };
        started
            .recv()
            .expect("hot reader exited before its first peek");
        reader
    }

    fn finish(mut self) -> Reads {
        self.stop.store(true, SeqCst);
        self.thread
            .take()
            .unwrap()
            .join()
            .expect("hot reader panicked")
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stop.store(true, SeqCst);
        if let Some(thread) = self.thread.take() {
            // Never double-panic during unwinding; finish() checks normal exit.
            let _ = thread.join();
        }
    }
}

fn key(i: u64, hits: u64) -> (&'static str, u64) {
    (if i < hits { "target" } else { "other" }, i)
}

pub(super) async fn prefixes(n: u64) {
    assert!(
        n >= 100 && n.is_multiple_of(100),
        "prefix_invalidation requires SWR_KEYS to be a positive multiple of 100"
    );
    for percent in [0, 1, 100] {
        // Fresh cache and meter for every ratio; no previous case's tasks,
        // invalidation state, loaders or high-water marks carry over.
        let meter = Arc::new(Meter::default());
        let client = meter.client();
        let hits = n * percent / 100;
        for i in 0..n {
            client.set::<_, _, ()>(key(i, hits), i);
        }
        client.set::<_, _, ()>(("hot", 0_u64), 7_u64);
        let hot = client.observe::<_, u64, ()>(("hot", 0_u64), client.default_options().clone());
        let reader = Reader::start(client.clone());
        let start = Instant::now();
        client.invalidate("target");
        let invalidate = start.elapsed();
        let reads = reader.finish();

        // No assertions, joins, fetches, GC or output in the invalidate timer.
        assert!(reads.count > 0 && reads.valid);
        let reloads = Arc::new(AtomicU64::new(0));
        for i in 0..n {
            let state = client.peek::<_, u64, ()>(key(i, hits)).unwrap();
            assert_eq!(*state.data.unwrap(), i, "invalidate must retain stale data");
            assert!(!state.is_validating);
            let calls = reloads.clone();
            let data = client
                .fetch(
                    key(i, hits),
                    move |_| {
                        calls.fetch_add(1, SeqCst);
                        async move { Ok::<_, ()>(i + n) }
                    },
                    ReadPolicy::EnsureFresh,
                )
                .await
                .unwrap();
            assert_eq!(*data, if i < hits { i + n } else { i });
        }
        assert_eq!(reloads.load(SeqCst), hits);
        drop(hot);
        tokio::time::advance(Duration::from_secs(1)).await;
        meter.wait_drained().await;
        for i in 0..n {
            assert!(client.peek::<_, u64, ()>(key(i, hits)).is_none());
        }
        assert!(client.peek::<_, u64, ()>(("hot", 0_u64)).is_none());
        println!(
            "prefix_time keys={n} hit_percent={percent} invalidate_ns={} hot_peek_max_ns={}",
            invalidate.as_nanos(),
            reads.max.as_nanos()
        );
        println!(
            "prefix_result keys={n} hit_percent={percent} matched={hits} reloads={} hot_reads={} retained_keys=0",
            reloads.load(SeqCst),
            reads.count
        );
        meter.report();
        let weak = client.downgrade();
        drop(client);
        assert!(weak.upgrade().is_none());
    }
}

pub(super) async fn idle(n: u64, shared_gc: bool) {
    let meter = Arc::new(Meter::default());
    let client = meter.client();
    let payload = Arc::new(());
    let start = Instant::now();
    // No await: all keys have the same finite idle deadline and must coexist.
    for i in 0..n {
        client.set::<_, _, ()>(("idle", i), payload.clone());
    }
    let populate = start.elapsed();
    assert_eq!(Arc::strong_count(&payload), n as usize + 1);
    let [queued, _] = meter.usage();
    if shared_gc {
        assert!(
            queued.total <= 2,
            "{n} co-resident idle keys spawned {} tasks before yielding",
            queued.total
        );
    }
    // Yield, but do not await a timer (which could auto-advance paused time).
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(Arc::strong_count(&payload), n as usize + 1);
    let [tasks, timers] = meter.usage();
    if shared_gc {
        assert!(
            tasks.total <= 2 && tasks.peak <= 2 && timers.peak <= 2,
            "shared GC must not allocate one sleeping task/timer per idle key: tasks={} peak={} timers_peak={}",
            tasks.total,
            tasks.peak,
            timers.peak
        );
    }
    let start = Instant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    meter.wait_drained().await;
    let reclaim = start.elapsed();
    for i in 0..n {
        assert!(client.peek::<_, Arc<()>, ()>(("idle", i)).is_none());
    }
    assert_eq!(Arc::strong_count(&payload), 1);
    println!(
        "idle_time keys={n} populate_ns={} reclaim_ns={}",
        populate.as_nanos(),
        reclaim.as_nanos()
    );
    println!(
        "idle_result keys={n} queued_tasks={} resident_tasks={} resident_timers={} retained_keys=0 retained_payloads=0",
        queued.total, tasks.live, timers.live
    );
    meter.report();
    let weak = client.downgrade();
    drop(client);
    assert!(weak.upgrade().is_none());
}

pub(super) async fn shared_gc_deadlines(n: u64) {
    let meter = Arc::new(Meter::default());
    let client = meter.client();
    let payload = Arc::new(());
    let mut deadlines = Vec::with_capacity((2 * n + 2) as usize);
    let origin = tokio::time::Instant::now();
    let insert = |key, deadline| {
        let options = swr_core::QueryOptions {
            gc_time: deadline,
            ..client.default_options().clone()
        };
        let handle = client.observe::<_, Arc<()>, ()>(("deadline", key), options);
        client.set::<_, _, ()>(("deadline", key), payload.clone());
        drop(handle);
    };
    // Long controls also exercise mixed deadlines when SWR_KEYS is only one.
    for (key, millis) in [(2 * n, 180), (2 * n + 1, 200)] {
        let deadline = Duration::from_millis(millis);
        insert(key, deadline);
        deadlines.push((key, deadline));
    }
    // Every insertion advances the earliest deadline, without polling GC.
    // Sub-millisecond offsets stay distinct even at the SWR_KEYS upper bound.
    for i in 0..n {
        let deadline = Duration::from_millis(120) + Duration::from_nanos(n - i);
        insert(i, deadline);
        deadlines.push((i, deadline));
    }
    let [queued, timers] = meter.usage();
    assert!(
        queued.total == 1 && queued.peak == 1 && timers.total == 0,
        "descending deadlines spawned {} tasks before yielding (peak={}, timers={})",
        queued.total,
        queued.peak,
        timers.total
    );
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    let [sleeping, timers] = meter.usage();
    assert_eq!(tokio::time::Instant::now(), origin);
    assert_eq!(sleeping.live, 1, "GC must remain resident while sleeping");
    assert_eq!(timers.live, 1, "GC must have entered sleep");
    // Interrupt the resident sleep with another synchronous burst. Interleave
    // earlier and later bands; only the earlier band moves the minimum.
    for i in 0..n {
        let millis = if i % 2 == 0 { 40 } else { 80 };
        let deadline = Duration::from_millis(millis) + Duration::from_nanos(n - i);
        insert(n + i, deadline);
        deadlines.push((n + i, deadline));
    }
    let [rescheduled, _] = meter.usage();
    println!(
        "mixed_deadlines keys={} queued={} extra_spawns_while_asleep={}",
        deadlines.len(),
        queued.total,
        rescheduled.total - sleeping.total,
    );
    assert_eq!(rescheduled.total, sleeping.total, "reuse the sleeping task");
    assert_eq!(Arc::strong_count(&payload), deadlines.len() + 1);
    // Check both sides of every deadline band. The offsets are below 1 ms;
    // allow Tokio's millisecond timer resolution, not a long drain timeout.
    // A fixed number of full scans is O(n), not one full scan per deadline.
    for millis in [39, 42, 79, 82, 119, 122, 179, 182, 199, 202] {
        let elapsed = Duration::from_millis(millis);
        tokio::time::advance(origin + elapsed - tokio::time::Instant::now()).await;
        let expected = deadlines.iter().filter(|(_, at)| *at > elapsed).count();
        // A large band takes several GC batches. Bound the wait without
        // advancing the clock or assuming a fixed executor poll budget.
        for _ in 0..n.max(64) {
            tokio::task::yield_now().await;
            if Arc::strong_count(&payload) == expected + 1 {
                break;
            }
        }
        assert_eq!(tokio::time::Instant::now(), origin + elapsed);
        let mut retained = 0;
        for &(key, deadline) in &deadlines {
            let present = client.peek::<_, Arc<()>, ()>(("deadline", key)).is_some();
            assert_eq!(
                present,
                deadline > elapsed,
                "key {key}, deadline={deadline:?}, elapsed={elapsed:?}"
            );
            retained += usize::from(present);
        }
        assert_eq!(expected, retained);
        assert_eq!(Arc::strong_count(&payload), retained + 1);
        let [tasks, timers] = meter.usage();
        assert!(tasks.peak <= 2 && timers.peak <= 2);
    }
    let [tasks, timers] = meter.usage();
    assert_eq!(
        tasks.live, 0,
        "GC task must finish without dropping the client"
    );
    assert_eq!(timers.live, 0, "GC timers must drain naturally");
    meter.report();
    let weak = client.downgrade();
    drop(client);
    assert!(weak.upgrade().is_none());
}
