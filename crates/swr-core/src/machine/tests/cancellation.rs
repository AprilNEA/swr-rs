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
    let out = m.subscribe(&k, QueryOptions::default());
    let sub = out.outcome.sub_id;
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
    assert!(m.snapshot(&k).inflight.is_none());
    assert!(m.entry(&k).is_invalidated());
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
    assert!(m.snapshot(&k).data.is_none());
    assert!(m.snapshot(&k).error.is_none());
    let out = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [3]);
    m.commit_ok(&k, 1, 99);
    assert_eq!(m.snapshot(&k).inflight, Some(3));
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
    let ReadOutcome::Wait {
        waiter: Some(old), ..
    } = out.outcome
    else {
        panic!("registered waiter")
    };
    drop(m.inner.remove_entry_for_test(&k));
    let out = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(wait_target(&out), 1);
    let ReadOutcome::Wait {
        waiter: Some(current),
        ..
    } = out.outcome
    else {
        panic!("registered waiter")
    };
    m.handle(Event::WaiterDropped(old));
    assert_eq!(m.entry(&k).waiters, 1);
    assert_eq!(m.snapshot(&k).inflight, Some(1));
    m.handle(Event::WaiterDropped(current));
    assert_eq!(m.entry(&k).waiters, 0);
    assert!(m.snapshot(&k).inflight.is_none());
}

#[test]
fn duplicate_unsubscribe_preserves_the_remaining_subscription() {
    let mut m = Machine::new();
    m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
    let k = key("shared");
    let started = m.subscribe(&k, QueryOptions::default());
    let first = started.outcome.sub_id;
    let joined = m.subscribe(&k, QueryOptions::default());
    let second = joined.outcome.sub_id;
    assert_eq!(start_fetch_seqs(&started.effects), [1]);
    assert_eq!(start_fetch_seqs(&joined.effects), []);

    m.unsubscribe(&k, first);
    let duplicate = m.unsubscribe(&k, first);
    assert!(duplicate.effects.is_empty());
    assert_eq!(m.snapshot(&k).inflight, Some(1));

    let last = m.unsubscribe(&k, second);
    assert!(m.snapshot(&k).inflight.is_none());
    assert!(
        last.effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReleaseSignal(_)))
    );
}

#[test]
fn old_waiter_cannot_poke_a_rebuilt_entry() {
    let mut m = Machine::new();
    let k = key("waiter");
    let ReadOutcome::Wait { entry, .. } = m.read(&k, ReadPolicy::EnsureFresh).outcome else {
        panic!("waiting read")
    };
    drop(m.inner.remove_entry_for_test(&k));
    m.mutate_set(&k, 7);
    m.read(&k, ReadPolicy::CacheOnly);
    let version = m.snapshot(&k).version;
    assert!(m.handle(Event::WaitPoke(entry, version)).effects.is_empty());
    assert!(m.snapshot(&k).inflight.is_none());
    assert_eq!(m.data_u32(&k), Some(7));
}
