use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use swr_core::{CancellationPolicy, Instant, QueryOptions, Runtime, RuntimeFuture, SwrClient};

#[derive(Default)]
struct Count {
    total: AtomicUsize,
    live: AtomicUsize,
    peak: AtomicUsize,
    panics: AtomicUsize,
}

#[derive(Clone, Copy)]
pub(super) struct Usage {
    pub total: usize,
    pub live: usize,
    pub peak: usize,
}

struct Ticket(Arc<Count>);

impl Ticket {
    fn new(count: &Arc<Count>) -> Self {
        count.total.fetch_add(1, SeqCst);
        let live = count.live.fetch_add(1, SeqCst) + 1;
        count.peak.fetch_max(live, SeqCst);
        Self(count.clone())
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.panics.fetch_add(1, SeqCst);
        }
        self.0.live.fetch_sub(1, SeqCst);
    }
}

#[derive(Default)]
pub(super) struct Meter {
    tasks: Arc<Count>,
    timers: Arc<Count>,
}

impl Runtime for Meter {
    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    fn spawn(&self, future: RuntimeFuture) {
        // Include queued work that has not been polled yet.
        let ticket = Ticket::new(&self.tasks);
        tokio::spawn(async move {
            let _ticket = ticket;
            future.await;
        });
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        let ticket = Ticket::new(&self.timers);
        Box::pin(async move {
            let _ticket = ticket;
            tokio::time::sleep_until(at.into()).await;
        })
    }
}

impl Meter {
    pub(super) fn client(self: &Arc<Self>) -> SwrClient {
        SwrClient::builder()
            .cancellation_policy(CancellationPolicy::CancelWhenUnused)
            .default_options(QueryOptions {
                gc_time: Duration::from_millis(100),
                ..QueryOptions::immutable()
            })
            .build(self.clone())
    }

    pub(super) fn spawned(&self) -> usize {
        self.tasks.total.load(SeqCst)
    }

    pub(super) fn live(&self) -> usize {
        self.tasks.live.load(SeqCst)
    }

    pub(super) fn usage(&self) -> [Usage; 2] {
        [&self.tasks, &self.timers].map(|counter| Usage {
            total: counter.total.load(SeqCst),
            live: counter.live.load(SeqCst),
            peak: counter.peak.load(SeqCst),
        })
    }

    pub(super) fn report(&self) {
        for (name, counter) in [("tasks", &self.tasks), ("timers", &self.timers)] {
            assert_eq!(counter.panics.load(SeqCst), 0, "panic in {name}");
            println!(
                "{name}: total={} peak={} live={}",
                counter.total.load(SeqCst),
                counter.peak.load(SeqCst),
                counter.live.load(SeqCst)
            );
        }
    }

    // Wait for natural cleanup, before dropping the client or the executor.
    pub(super) async fn drained(&self) {
        self.wait_drained().await;
        self.report();
    }

    // Separate elapsed measurements from printing their results.
    pub(super) async fn wait_drained(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.live() != 0 || self.timers.live.load(SeqCst) != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("SWR work did not drain");
    }
}
