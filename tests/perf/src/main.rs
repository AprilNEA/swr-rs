use std::future::{Future, poll_fn};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use swr_core::{QueryOptions, ReadPolicy, Runtime, RuntimeFuture, SwrClient};
use tokio::sync::{Barrier, Semaphore};
use tokio::task::JoinHandle;

const LIMIT: Duration = Duration::from_secs(30);

// Real monotonic clock and a two-worker Tokio executor, not a frozen-clock pump.
// Track adapter-owned tasks solely to abort/drain them outside measured regions.
#[derive(Default)]
struct Host {
    tasks: Mutex<Vec<JoinHandle<()>>>,
}
impl Runtime for Host {
    fn now(&self) -> swr_core::Instant {
        swr_core::Instant::now()
    }
    fn spawn(&self, future: RuntimeFuture) {
        self.tasks.lock().unwrap().push(tokio::spawn(future));
    }
    fn sleep_until(&self, at: swr_core::Instant) -> RuntimeFuture {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(at)))
    }
}
impl Host {
    async fn drain(&self) {
        loop {
            let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
            if tasks.is_empty() {
                break;
            }
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                match task.await {
                    Ok(()) => {}
                    Err(error) => assert!(error.is_cancelled(), "adapter task panicked: {error}"),
                }
            }
        }
    }
}
fn client(host: &Arc<Host>) -> SwrClient {
    SwrClient::builder()
        .default_options(QueryOptions::immutable())
        .build(host.clone())
}
async fn forbidden(_: (u64,)) -> Result<u64, ()> {
    panic!("hit-only scenario invoked loader")
}
fn seed(client: &SwrClient, keys: u64) {
    for key in 0..keys {
        client.set::<_, u64, ()>((key,), key + 42);
    }
}
fn check_peek(client: &SwrClient, key: u64, expected: u64) {
    let state = black_box(client.peek::<_, u64, ()>((black_box(key),))).expect("cached key");
    assert_eq!(*state.data.expect("cached data"), expected);
    assert!(!state.is_loading && !state.is_validating && state.error.is_none());
}
fn report(case: &str, operations: usize, elapsed: Duration) {
    println!(
        "{case},{operations},{},{:.3}",
        elapsed.as_nanos(),
        elapsed.as_nanos() as f64 / operations as f64
    );
}
async fn hot_peek() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    seed(&client, 1);
    let start = Instant::now();
    for _ in 0..100_000 {
        check_peek(&client, 0, 42);
    }
    report("hot_peek", 100_000, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn hot_cache_only() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    seed(&client, 1);
    let start = Instant::now();
    for _ in 0..10_000 {
        let value = black_box(
            client
                .fetch((0u64,), forbidden, ReadPolicy::CacheOnly)
                .await,
        )
        .unwrap();
        assert_eq!(*value, 42);
    }
    report("hot_cache_only", 10_000, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn multi_key_write_read() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    let start = Instant::now();
    for round in 0..5u64 {
        for key in 0..1_000u64 {
            client.set::<_, u64, ()>((key,), key + round);
            check_peek(&client, key, key + round);
        }
    }
    // A unit is a set-plus-peek pair, not a single API call.
    report("multi_key_write_peek_pair", 5_000, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn multi_key_cache_only() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    seed(&client, 1_000);
    let start = Instant::now();
    for index in 0..5_000u64 {
        let key = index % 1_000;
        let value = client
            .fetch((key,), forbidden, ReadPolicy::CacheOnly)
            .await
            .unwrap();
        assert_eq!(*black_box(value), key + 42);
    }
    report("multi_key_cache_only_1000keys", 5_000, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn concurrent_reads() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    seed(&client, 128);
    let barrier = Arc::new(Barrier::new(9));
    let mut readers = Vec::new();
    for reader in 0..8u64 {
        let client = client.clone();
        let barrier = barrier.clone();
        readers.push(tokio::spawn(async move {
            barrier.wait().await;
            for index in 0..1_000u64 {
                let key = (index + reader) % 128;
                let value = client
                    .fetch((key,), forbidden, ReadPolicy::CacheOnly)
                    .await
                    .unwrap();
                assert_eq!(*black_box(value), key + 42);
                // Explicitly allow interleaving; Tokio does not preempt ready futures.
                if index % 32 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }
    let start = Instant::now();
    barrier.wait().await;
    for reader in readers {
        reader.await.unwrap();
    }
    report("concurrent_cache_only_8readers", 8_000, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn deduplicated_miss() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    let calls = Arc::new(AtomicUsize::new(0));
    let polled = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Semaphore::new(0));
    let mut readers = Vec::new();
    let start = Instant::now();
    for _ in 0..64 {
        let client = client.clone();
        let calls = calls.clone();
        let polled = polled.clone();
        let gate = gate.clone();
        readers.push(tokio::spawn(async move {
            let fetch = client.fetch(
                (999u64,),
                move |_: (u64,)| {
                    let calls = calls.clone();
                    let gate = gate.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        gate.acquire().await.unwrap().forget();
                        Ok::<u64, ()>(123)
                    }
                },
                ReadPolicy::EnsureFresh,
            );
            let mut fetch = std::pin::pin!(fetch);
            let mut first = true;
            let value = poll_fn(|cx| {
                let result = fetch.as_mut().poll(cx);
                if first {
                    assert!(
                        result.is_pending(),
                        "loader gate must keep initial reads pending"
                    );
                    first = false;
                    polled.fetch_add(1, Ordering::SeqCst);
                }
                result
            })
            .await
            .unwrap();
            assert_eq!(*value, 123);
        }));
    }
    // Release only after every caller has actually polled fetch, not just spawned.
    while polled.load(Ordering::SeqCst) != 64 || calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "same-key in-flight reads must coalesce"
    );
    gate.add_permits(1);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    check_peek(&client, 999, 123);
    report("same_key_miss_64waiters", 64, start.elapsed());
    drop(client);
    host.drain().await;
}
async fn subscription_churn() {
    let host = Arc::new(Host::default());
    let client = client(&host);
    seed(&client, 128);
    let start = Instant::now();
    for _ in 0..5 {
        let mut handles = Vec::with_capacity(1_000);
        for index in 0..1_000u64 {
            let key = index % 128;
            let handle = client.subscribe((key,), forbidden, QueryOptions::immutable());
            assert_eq!(*handle.snapshot().data.unwrap(), key + 42);
            handles.push(handle);
        }
        drop(handles);
        tokio::task::yield_now().await;
    }
    // A unit includes one mount, snapshot assertion and unmount.
    report("subscription_mount_snapshot_drop", 5_000, start.elapsed());
    // Separately verify notification liveness after churn and bulk unsubscribe.
    let mut handles = Vec::new();
    for _ in 0..512 {
        handles.push(client.subscribe((0u64,), forbidden, QueryOptions::immutable()));
    }
    // snapshot() does not mark a watch version as seen. Catch up every
    // receiver before the next write so an old notification cannot pass it.
    for value in [555, 777] {
        client.set::<_, u64, ()>((0u64,), value);
        for handle in &mut handles {
            handle.changed().await.unwrap();
            let state = handle.snapshot();
            assert_eq!(*state.data.unwrap(), value);
            assert!(state.error.is_none() && !state.is_loading && !state.is_validating);
            assert!(!state.is_mutating && !state.is_optimistic);
        }
    }
    drop(handles);
    client.set::<_, u64, ()>((0u64,), 888);
    check_peek(&client, 0, 888);
    drop(client);
    host.drain().await;
}
async fn suite() {
    println!("case,operations,elapsed_ns,ns_per_operation");
    tokio::time::timeout(LIMIT, hot_peek())
        .await
        .expect("hot peek deadline");
    tokio::time::timeout(LIMIT, hot_cache_only())
        .await
        .expect("CacheOnly deadline");
    tokio::time::timeout(LIMIT, multi_key_write_read())
        .await
        .expect("multi-key deadline");
    tokio::time::timeout(LIMIT, multi_key_cache_only())
        .await
        .expect("multi-key CacheOnly deadline");
    tokio::time::timeout(LIMIT, concurrent_reads())
        .await
        .expect("concurrent reads deadline");
    tokio::time::timeout(LIMIT, deduplicated_miss())
        .await
        .expect("deduplication deadline");
    tokio::time::timeout(LIMIT, subscription_churn())
        .await
        .expect("subscription deadline");
}
fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap()
        .block_on(suite());
}
#[cfg(test)]
mod tests {
    #[test]
    fn bounded_public_api_scenarios() {
        super::main();
    }
}
