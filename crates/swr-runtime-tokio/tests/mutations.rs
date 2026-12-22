//! Public mutation ordering regressions. Explicit polls control the interleaving;
//! none of these races depends on wall-clock timing.

use std::future::{Future, Ready, ready};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use swr_core::{
    CancellationPolicy, MutateOptions, QueryHandle, QueryOptions, ReadPolicy, RevalidateOutcome,
    SwrClient,
};
use swr_runtime_tokio::TokioRuntime;
use tokio::sync::oneshot;
use tokio::time::timeout;

type Error = &'static str;
type Reply = Result<Option<u32>, Error>;

fn initialized() -> (SwrClient, QueryHandle<u32, Error>) {
    let client = SwrClient::new(Arc::new(TokioRuntime::current()));
    client.set::<_, u32, Error>("k", 0);
    let handle = client.observe("k", QueryOptions::default());
    (client, handle)
}

fn options(optimistic: Option<u32>) -> MutateOptions<u32> {
    MutateOptions {
        optimistic,
        revalidate: false,
        ..Default::default()
    }
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

// The returned closure owns the pending future. Call it to finish a write
// (and check the caller's own result), or drop it to exercise cancellation.
fn begin(client: &SwrClient, opts: MutateOptions<u32>) -> impl FnOnce(Reply) + '_ {
    let (tx, rx) = oneshot::channel::<Reply>();
    let mut future = Box::pin(client.mutate("k", opts, async { rx.await.unwrap() }));
    assert!(poll_once(future.as_mut()).is_pending());
    move |reply| {
        tx.send(reply).unwrap();
        let Poll::Ready(result) = poll_once(future.as_mut()) else {
            panic!("a released mutation must finish");
        };
        assert_eq!(result.map(|v| v.map(|n| *n)).map_err(|e| *e), reply);
    }
}

fn counting_fetcher(calls: Arc<AtomicUsize>) -> impl Fn(&'static str) -> Ready<Result<u32, Error>> {
    move |_| {
        calls.fetch_add(1, SeqCst);
        ready(Ok(9))
    }
}

fn assert_cache(handle: &QueryHandle<u32, Error>, value: u32) {
    let state = handle.snapshot();
    assert_eq!(state.data.as_deref(), Some(&value));
    assert!(
        state.error.is_none(),
        "unexpected cache error: {:?}",
        state.error
    );
}

#[tokio::test(start_paused = true)]
async fn latest_non_optimistic_mutation_owns_success_commits() {
    for older_first in [true, false] {
        let (c, h) = initialized();
        let older = begin(&c, options(None));
        let newer = begin(&c, options(None));
        if older_first {
            older(Ok(Some(1)));
            assert_cache(&h, 0);
            newer(Ok(Some(2)));
        } else {
            newer(Ok(Some(2)));
            assert_cache(&h, 2);
            older(Ok(Some(1)));
        }
        assert_cache(&h, 2);
    }
}

#[tokio::test(start_paused = true)]
async fn superseded_failure_or_drop_cannot_pollute_the_latest_write() {
    for cancel in [true, false] {
        for older_first in [true, false] {
            let (c, h) = initialized();
            let older = begin(&c, options(Some(1)));
            let newer = begin(&c, options(Some(2)));
            let finish_older = || {
                if cancel {
                    drop(older)
                } else {
                    older(Err("old"))
                }
            };
            if older_first {
                finish_older();
                assert_cache(&h, 2);
                newer(Ok(Some(20)));
            } else {
                newer(Ok(Some(20)));
                finish_older();
            }
            assert_cache(&h, 20);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn overlapping_failures_or_cancellation_restore_the_committed_baseline() {
    for cancel in [true, false] {
        for older_first in [true, false] {
            let (c, h) = initialized();
            let baseline = h.snapshot().updated_at;
            let older = begin(&c, options(Some(1)));
            assert_cache(&h, 1);
            let newer = begin(&c, options(Some(2)));
            assert_cache(&h, 2);
            let finish_newer = || {
                if cancel {
                    drop(newer)
                } else {
                    newer(Err("new"))
                }
            };
            if older_first {
                older(Err("old"));
                assert_cache(&h, 2);
                finish_newer();
            } else {
                finish_newer();
                assert_cache(&h, 0);
                older(Err("old"));
            }
            assert_cache(&h, 0);
            assert_eq!(h.snapshot().updated_at, baseline);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn set_supersedes_pending_success_and_failure() {
    for optimistic in [None, Some(1)] {
        for reply in [Ok(Some(9)), Err("obsolete")] {
            let (c, h) = initialized();
            let finish = begin(&c, options(optimistic));
            c.set::<_, u32, Error>("k", 42);
            finish(reply);
            assert_cache(&h, 42);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn ensure_fresh_never_accepts_an_optimistic_overlay() {
    for stale in [false, true] {
        let (c, h) = initialized();
        if stale {
            tokio::time::advance(Duration::from_secs(3)).await;
        }
        let finish = begin(&c, options(Some(7)));
        assert_cache(&h, 7);
        let mut read = pin!(c.fetch("k", |_| ready(Ok::<u32, Error>(9)), ReadPolicy::EnsureFresh));
        assert!(poll_once(read.as_mut()).is_pending());
        finish(Err("rejected"));
        let value = timeout(Duration::from_secs(1), read)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*value, 9);
        assert_cache(&h, 9);
    }
}

#[tokio::test(start_paused = true)]
async fn already_waiting_read_skips_an_overlay_even_after_a_missed_commit() {
    let (c, h) = initialized();
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut read = pin!(c.fetch("k", |_| ready(Ok::<u32, Error>(9)), ReadPolicy::EnsureFresh));
    assert!(poll_once(read.as_mut()).is_pending());
    c.set::<_, u32, Error>("k", 4);
    // The watch channel coalesces the authoritative set and the next overlay.
    let finish = begin(&c, options(Some(7)));
    assert!(poll_once(read.as_mut()).is_pending());
    finish(Ok(Some(8)));
    assert_eq!(
        *timeout(Duration::from_secs(1), read)
            .await
            .unwrap()
            .unwrap(),
        8
    );
    assert_cache(&h, 8);
}

#[tokio::test(start_paused = true)]
async fn manual_refresh_survives_supersession_and_waits_for_the_last_writer() {
    for older_first in [false, true] {
        for local_set in [false, true] {
            let (c, _) = initialized();
            let calls = Arc::new(AtomicUsize::new(0));
            let mut h = c.subscribe(
                "k",
                counting_fetcher(calls.clone()),
                QueryOptions::immutable(),
            );
            let older = begin(&c, options(None));
            assert_eq!(h.revalidate(), RevalidateOutcome::Deferred);
            assert_eq!(
                c.revalidate::<_, u32, Error>("k"),
                RevalidateOutcome::Deferred
            );
            let newer = begin(&c, options(Some(7)));
            assert_eq!(
                c.revalidate_key(h.key().clone()),
                RevalidateOutcome::Deferred
            );
            assert_eq!(h.revalidator().revalidate(), RevalidateOutcome::Deferred);
            let check_pending = async || {
                if local_set {
                    c.set::<_, u32, Error>("k", 42);
                }
                let state = h.snapshot();
                assert!(state.is_mutating && !state.is_validating);
                assert_eq!(state.is_optimistic, older_first && !local_set);
                tokio::task::yield_now().await;
                assert_eq!(
                    calls.load(SeqCst),
                    0,
                    "refresh started before the last writer exited"
                );
            };
            if older_first {
                older(Err("superseded"));
                check_pending().await;
                newer(Ok(Some(8)));
            } else {
                newer(Ok(Some(8)));
                check_pending().await;
                older(Err("superseded"));
            }
            assert_cache(&h, if local_set { 42 } else { 8 });
            assert!(!h.snapshot().is_mutating);
            assert_eq!(
                h.revalidator().revalidate(),
                RevalidateOutcome::AlreadyInFlight
            );
            while h.snapshot().is_validating {
                timeout(Duration::from_secs(1), h.changed())
                    .await
                    .unwrap()
                    .unwrap();
            }
            assert_cache(&h, 9);
            tokio::time::sleep(Duration::from_secs(10)).await;
            assert_eq!(
                calls.load(SeqCst),
                1,
                "deferred refreshes were not coalesced"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_reader_skips_a_replacement_invalidated_during_the_write() {
    let (c, h) = initialized();
    let finish = begin(&c, options(Some(7)));
    let mut read = pin!(c.fetch("k", |_| ready(Ok::<u32, Error>(9)), ReadPolicy::EnsureFresh));
    assert!(poll_once(read.as_mut()).is_pending());
    c.invalidate("k");
    finish(Ok(Some(8)));
    assert_cache(&h, 8);
    assert!(poll_once(read.as_mut()).is_pending());
    assert_eq!(
        *timeout(Duration::from_secs(1), read)
            .await
            .unwrap()
            .unwrap(),
        9
    );
}

#[tokio::test(start_paused = true)]
async fn latest_revalidate_policy_survives_older_mutation_finishing_last() {
    for revalidate in [false, true] {
        let (c, _) = initialized();
        let mut h = c.subscribe("k", |_| ready(Ok::<u32, Error>(9)), Default::default());
        let older = begin(
            &c,
            MutateOptions {
                revalidate: !revalidate,
                ..options(None)
            },
        );
        let newer = begin(
            &c,
            MutateOptions {
                revalidate,
                ..options(None)
            },
        );
        newer(Ok(Some(2)));
        assert_cache(&h, 2);
        assert!(!h.snapshot().is_validating);
        older(Ok(Some(1)));
        assert_cache(&h, 2);
        assert_eq!(h.snapshot().is_validating, revalidate);
        timeout(Duration::from_secs(1), async {
            while h.snapshot().is_validating {
                h.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_cache(&h, if revalidate { 9 } else { 2 });
    }
}

#[tokio::test(start_paused = true)]
async fn first_subscription_during_a_canceled_write_recovers_only_while_observed() {
    for keep in [false, true] {
        let c = SwrClient::builder()
            .cancellation_policy(CancellationPolicy::CancelWhenUnused)
            .build(Arc::new(TokioRuntime::current()));
        let calls = Arc::new(AtomicUsize::new(0));
        let finish = begin(&c, options(None));
        let h = c.subscribe(
            "k",
            counting_fetcher(calls.clone()),
            QueryOptions::immutable(),
        );
        assert!(h.snapshot().is_mutating);
        assert!(!h.snapshot().is_validating);
        let remaining = keep.then_some(h);
        drop(finish);
        tokio::time::sleep(Duration::from_millis(1)).await;
        if let Some(h) = remaining {
            assert_cache(&h, 9);
            assert!(!h.snapshot().is_mutating);
            assert!(!h.snapshot().is_validating);
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(calls.load(SeqCst), usize::from(keep));
    }
}

#[tokio::test(start_paused = true)]
async fn coalesced_manual_and_stale_reads_keep_background_refresh_alive() {
    let c = SwrClient::builder()
        .cancellation_policy(CancellationPolicy::CancelWhenUnused)
        .build(Arc::new(TokioRuntime::current()));
    c.set::<_, u32, Error>("k", 5);
    let (release, receive) = oneshot::channel();
    let receive = Arc::new(std::sync::Mutex::new(Some(receive)));
    let calls = Arc::new(AtomicUsize::new(0));
    let fetcher = {
        let calls = calls.clone();
        move |_| {
            calls.fetch_add(1, SeqCst);
            let receive = receive.lock().unwrap().take().expect("duplicate refresh");
            async move { Ok::<u32, Error>(receive.await.unwrap()) }
        }
    };
    let h = c.subscribe("k", fetcher.clone(), QueryOptions::immutable());
    let finish = begin(&c, options(None));
    c.invalidate("k");
    assert_eq!(h.revalidate(), RevalidateOutcome::Deferred);
    assert_eq!(
        *c.fetch("k", fetcher, ReadPolicy::StaleWhileRevalidate)
            .await
            .unwrap(),
        5
    );
    drop(finish);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(calls.load(SeqCst), 1);
    drop(h);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(c.peek::<_, u32, Error>("k").unwrap().is_validating);
    release.send(9).expect("background refresh was canceled");
    tokio::time::sleep(Duration::from_millis(1)).await;
    let state = c.peek::<_, u32, Error>("k").unwrap();
    assert_eq!(state.data.as_deref(), Some(&9));
    assert!(!state.is_validating);
    assert!(state.error.is_none());
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(calls.load(SeqCst), 1);
}
