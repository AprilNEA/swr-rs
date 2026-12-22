//! Deterministic worker admission and failure recovery regressions.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use swr::ReadPolicy;
use swr_core::Fetcher;
use swr_ureq::JsonFetcher;

#[tokio::test]
async fn cancelled_same_key_restarts_keep_worker_permits() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let live = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
        let fetcher = JsonFetcher::new(ureq::Agent::new_with_defaults(), {
            let gate = Arc::clone(&gate);
            let live = Arc::clone(&live);
            let peak = Arc::clone(&peak);
            move |_, key: &'static str| {
                assert_eq!(key, "same-key");
                let count = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(count, Ordering::SeqCst);
                started.send(()).unwrap();
                let (lock, wake) = &*gate;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = wake.wait(released).unwrap();
                }
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(7u32)
            }
        })
        .with_max_concurrency(NonZeroUsize::new(2).unwrap());

        // Aborting each waiter leaves its admitted worker running.
        for _ in 0..2 {
            let reader = tokio::spawn(fetcher.clone().fetch("same-key"));
            starts.recv().await.unwrap();
            reader.abort();
            assert!(reader.await.unwrap_err().is_cancelled());
        }
        // Repeatedly remount the same key, polling and dropping the queued
        // future. No timing-based assertion is needed: admission stays full.
        for _ in 0..100 {
            let mut reader = fetcher.clone().fetch("same-key");
            assert!(matches!(
                reader
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop())),
                Poll::Pending
            ));
            drop(reader);
        }
        assert_eq!(live.load(Ordering::SeqCst), 2);
        assert!(starts.try_recv().is_err());
        {
            let (lock, wake) = &*gate;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        assert_eq!(fetcher.fetch("same-key").await.unwrap(), 7);
        assert_eq!(live.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        // Every detached worker has now exited its exchange; the next request
        // proves admission was released rather than tied to the cancelled rx.
        assert_eq!(fetcher.fetch("same-key").await.unwrap(), 7);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn worker_panic_returns_io_and_same_cache_key_recovers() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let calls = Arc::new(AtomicUsize::new(0));
        let fetcher = JsonFetcher::new(ureq::Agent::new_with_defaults(), move |_, _: &str| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected exchange panic");
            }
            Ok(42u32)
        })
        .with_max_concurrency(NonZeroUsize::new(1).unwrap());
        let client = swr::client();
        let error = client
            .fetch("same-key", fetcher.clone(), ReadPolicy::EnsureFresh)
            .await
            .unwrap_err();
        assert!(matches!(error, swr_core::FetchError::Fetch(error) if matches!(&*error, ureq::Error::Io(_))));
        assert_eq!(
            *client
                .fetch("same-key", fetcher, ReadPolicy::EnsureFresh)
                .await
                .unwrap(),
            42
        );
    })
    .await
    .unwrap();
}

struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let (lock, wake) = &*self.0;
        *lock.lock().unwrap() = true;
        wake.notify_all();
    }
}

#[tokio::test]
async fn swr_cancel_and_remount_same_key_stays_bounded() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let release = ReleaseOnDrop(Arc::clone(&gate));
        let calls = Arc::new(AtomicUsize::new(0));
        let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
        let fetcher = JsonFetcher::new(ureq::Agent::new_with_defaults(), {
            let calls = Arc::clone(&calls);
            move |_, _: &'static str| {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                started.send(call).unwrap();
                let (lock, wake) = &*gate;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = wake.wait(released).unwrap();
                }
                Ok(call)
            }
        })
        .with_max_concurrency(NonZeroUsize::new(1).unwrap());
        let client = swr::SwrClient::builder()
            .cancellation_policy(swr::CancellationPolicy::CancelWhenUnused)
            .build(Arc::new(swr::TokioRuntime::current()));
        let first = client.subscribe("same-key", fetcher.clone(), Default::default());
        assert_eq!(starts.recv().await.unwrap(), 1);
        drop(first);
        for _ in 0..100 {
            let queued = client.subscribe("same-key", fetcher.clone(), Default::default());
            tokio::task::yield_now().await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            drop(queued);
        }
        let mut fresh = client.subscribe("same-key", fetcher, Default::default());
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(release);
        while fresh.snapshot().is_validating {
            fresh.changed().await.unwrap();
        }
        assert_eq!(fresh.snapshot().data.as_deref(), Some(&2));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(fresh.snapshot().error.is_none());
        drop(fresh);
        drop(client);
    })
    .await
    .unwrap();
}
