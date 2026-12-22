use super::*;

/// Retiring the last consumer fences even a result that already completed.
/// Signals must remain inert until the shell runs effects outside its lock.
#[test]
fn cancellation_fences_late_commits_and_defers_waker() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::task::{Context, Wake, Waker};

    struct Wakes(AtomicU32);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let mut m = Machine::new();
    m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
    let k = key("cancel");
    let (sub, out) = m.subscribe(&k, QueryOptions::default());
    let mut cancel = out
        .effects
        .into_iter()
        .find_map(|effect| match effect {
            Effect::StartFetch { cancel, .. } => cancel,
            _ => None,
        })
        .expect("opt-in signal");
    let wake_count = Arc::new(Wakes(AtomicU32::new(0)));
    let waker = Waker::from(wake_count.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(Pin::new(&mut cancel).poll(&mut cx).is_pending());
    let out = m.unsubscribe(&k, sub);
    assert!(m.entry(&k).inflight.is_none());
    assert!(m.entry(&k).invalidated_at.is_some());
    assert_eq!(
        wake_count.0.load(Ordering::SeqCst),
        0,
        "handle did not wake under lock"
    );
    drop(out);
    assert_eq!(
        wake_count.0.load(Ordering::SeqCst),
        1,
        "shell release wakes task"
    );
    assert!(m.commit_ok(&k, 1, 99).effects.is_empty());
    assert!(m.commit_err(&k, 1, "late").effects.is_empty());
    assert!(m.entry(&k).data.is_none());
    assert!(m.entry(&k).error.is_none());
    let (_, out) = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [3]);
    m.commit_ok(&k, 1, 99);
    assert_eq!(m.entry(&k).inflight, Some(3));
    m.commit_ok(&k, 3, 7);
    assert_eq!(m.data_u32(&k), Some(7));
}

/// A late waiter destructor must not remove a rebuilt entry's new waiter.
#[test]
fn cancellation_waiter_drop_is_incarnation_fenced() {
    let mut m = Machine::new();
    m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
    let k = key("cancel");
    let out = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(wait_target(&out), 1);
    let old_incarnation = m.incarnation(&k);
    drop(m.inner.remove_entry_for_test(&k));
    let out = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(wait_target(&out), 1);
    m.handle(Event::WaiterDropped {
        key: k.clone(),
        incarnation: old_incarnation,
    });
    assert_eq!(m.entry(&k).waiters, 1);
    assert_eq!(m.entry(&k).inflight, Some(1));
    let incarnation = m.incarnation(&k);
    m.handle(Event::WaiterDropped {
        key: k.clone(),
        incarnation,
    });
    assert_eq!(m.entry(&k).waiters, 0);
    assert!(m.entry(&k).inflight.is_none());
}

#[test]
fn duplicate_unsubscribe_preserves_the_remaining_subscription() {
    let mut m = Machine::new();
    m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
    let k = key("shared");
    let (first, started) = m.subscribe(&k, QueryOptions::default());
    let (second, joined) = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&started.effects), [1]);
    assert_eq!(start_fetch_seqs(&joined.effects), []);

    m.unsubscribe(&k, first);
    let duplicate = m.unsubscribe(&k, first);
    assert!(duplicate.effects.is_empty());
    assert_eq!(m.entry(&k).inflight, Some(1));

    let last = m.unsubscribe(&k, second);
    assert!(m.entry(&k).inflight.is_none());
    assert!(
        last.effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReleaseFetchSignal(_)))
    );
}
