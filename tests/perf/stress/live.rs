use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use swr_core::{QueryOptions, ReadPolicy, SwrClient};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

use super::runtime::Meter;

const WORKERS: u64 = 4;
const BATCHES: u64 = 48;
const WIDTH: u64 = 32;
const KEYS: u64 = WORKERS * BATCHES * WIDTH;

struct Record {
    revision: u64,
    _payload: Arc<()>,
}

// The pending loader owns the receiver. Its sender observes cancellation.
async fn cancel_and_recover(client: &SwrClient, id: u64) {
    let key = ("cancel", id);
    let (started, mut dropped) = oneshot::channel::<oneshot::Sender<()>>();
    let started = std::sync::Mutex::new(Some(started));
    let handle = client.subscribe(
        key,
        move |_| {
            let started = started.lock().unwrap().take().expect("duplicate flight");
            async move {
                let (done, release) = oneshot::channel();
                started.send(done).unwrap();
                release.await.unwrap();
                Ok::<_, ()>(0_u64)
            }
        },
        client.default_options().clone(),
    );
    let observer = client.observe::<_, u64, ()>(key, client.default_options().clone());
    let mut release = (&mut dropped).await.unwrap();
    drop(handle);
    assert!(
        !release.is_closed(),
        "remaining subscriber must keep the flight"
    );
    drop(observer);
    release.closed().await;
    let fresh = client
        .fetch(
            key,
            move |_| async move { Ok::<_, ()>(id) },
            ReadPolicy::EnsureFresh,
        )
        .await
        .unwrap();
    assert_eq!(*fresh, id);
}

async fn worker(client: SwrClient, first: u64, payload: Arc<()>) {
    for batch in 0..BATCHES {
        let watch = client.observe::<_, usize, ()>("pulse", client.default_options().clone());
        assert!(watch.snapshot().data.is_some());
        for offset in 0..WIDTH {
            let id = first + batch * WIDTH + offset;
            let key = ("cold", id);
            let handle = client.observe::<_, Record, ()>(key, client.default_options().clone());
            for revision in [id, id + 1] {
                client.set::<_, _, ()>(
                    key,
                    Record {
                        revision,
                        _payload: payload.clone(),
                    },
                );
                assert_eq!(
                    client
                        .peek::<_, Record, ()>(key)
                        .unwrap()
                        .data
                        .unwrap()
                        .revision,
                    revision
                );
            }
            let hit = client
                .fetch(
                    key,
                    |_| async { Err::<Record, _>(()) },
                    ReadPolicy::CacheOnly,
                )
                .await
                .unwrap();
            assert_eq!(hit.revision, id + 1);
            assert!(Arc::ptr_eq(&hit, &handle.snapshot().data.unwrap()));
            drop(handle);
        }
        cancel_and_recover(&client, first + batch).await;
        drop(watch);
        sleep(Duration::from_millis(8)).await;
    }
}

pub(super) async fn run(client: &SwrClient, meter: &Meter, seconds: u64) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    client.set::<_, _, ()>("pulse", 0_usize);
    let resident = client.subscribe(
        "pulse",
        move |_| std::future::ready(Ok::<_, ()>(counter.fetch_add(1, SeqCst) + 1)),
        QueryOptions {
            refresh_interval: Some(Duration::from_millis(25)),
            ..client.default_options().clone()
        },
    );
    let start = Instant::now();
    let mut epoch = 0;
    let mut next_report = Duration::ZERO;
    while start.elapsed() < Duration::from_secs(seconds) {
        let first = epoch * KEYS;
        let before = calls.load(SeqCst);
        let payload = Arc::new(());
        let mut workers = Vec::new();
        for w in 0..WORKERS {
            workers.push(tokio::spawn(worker(
                client.clone(),
                first + w * BATCHES * WIDTH,
                payload.clone(),
            )));
        }
        timeout(Duration::from_secs(20), async {
            for worker in workers {
                worker.await.unwrap();
            }
            // Only the persistent poller may remain between epochs. Never
            // reset the cache or abort its tasks to obtain this checkpoint.
            while Arc::strong_count(&payload) != 1 || meter.live() > 2 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("stalled worker or unreclaimed epoch");
        for id in first..first + KEYS {
            assert!(client.peek::<_, Record, ()>(("cold", id)).is_none());
        }
        assert!(calls.load(SeqCst) > before, "polling starved under writes");
        epoch += 1;
        if start.elapsed() >= next_report || start.elapsed().as_secs() >= seconds {
            println!(
                "elapsed_ms={} epochs={epoch} keys={} write_peek_pairs={} cancellations={} polls={} payloads={} live={}",
                start.elapsed().as_millis(),
                epoch * KEYS,
                2 * epoch * KEYS,
                epoch * WORKERS * BATCHES,
                calls.load(SeqCst),
                Arc::strong_count(&payload) - 1,
                meter.live()
            );
            next_report = start.elapsed() + Duration::from_secs(30);
        }
    }
    drop(resident);
    meter.drained().await;
    assert!(client.peek::<_, usize, ()>("pulse").is_none());
}
