use super::*;

#[test]
fn one_alarm_tracks_the_earliest_key_and_fences_obsolete_callbacks() {
    let mut m = Machine::new();
    let (a, b) = (key("a"), key("b"));
    let (late, old) = gc_timers(m.mutate_set(&a, 1).effects).pop().unwrap();
    assert!(gc_timers(m.mutate_set(&b, 2).effects).is_empty());
    let short = Read {
        policy: ReadPolicy::CacheOnly,
        query: registration(
            &b,
            QueryOptions {
                gc_time: Duration::from_secs(2),
                ..QueryOptions::default()
            },
        ),
    };
    let effects = m.handle(short).effects;
    assert!(matches!(effects.as_slice(), [Effect::ReleaseSignal(_)]));
    drop(effects);
    let mut token = old.clone();
    let (early, _cancel) = m.inner.resume_gc(&mut token).unwrap();
    assert_eq!(early, m.now + Duration::from_secs(2));
    assert!(m.inner.resume_gc(&mut token).is_none());
    let (again, current) = gc_timers(m.handle(Event::TimerFired(token.clone())).effects)
        .pop()
        .unwrap();
    assert_eq!(again, early);
    assert_eq!(m.inner.stats().idle_entries, 2);
    m.now = early;
    for stale in [old, token] {
        assert!(m.inner.abandon_timer(&stale).is_none());
        assert!(m.handle(Event::TimerFired(stale)).effects.is_empty());
    }
    let (next, wake) = gc_timers(m.handle(Event::TimerFired(current.clone())).effects)
        .pop()
        .unwrap();
    assert_eq!(next, late);
    assert!(m.inner.peek(&b).is_none());
    assert_eq!(m.data_u32(&a), Some(1));
    m.now = late;
    assert!(m.handle(Event::TimerFired(current)).effects.is_empty());
    assert_eq!(m.inner.stats().expirations, 1);
    m.handle(Event::TimerFired(wake));
    assert_eq!(m.inner.stats().expirations, 2);
    m.inner.idle.check(&m.inner.entries);
}

#[test]
fn large_deadline_ties_drain_in_bounded_batches() {
    let mut m = Machine::new();
    m.inner.idle = IdleQueue::new(Some(1024));
    let mut wakes = Vec::new();
    for i in 0..1024_u64 {
        let k = QueryKey::new::<u32, String>(("page", i));
        wakes.extend(gc_timers(m.mutate_set(&k, 1).effects));
    }
    assert_eq!(wakes.len(), 1);
    let at = wakes[0].0;
    m.now = at;
    let mut batches = 0;
    while let Some((next, token)) = wakes.pop() {
        assert_eq!(next, at);
        let output = m.handle(Event::TimerFired(token));
        assert!((1..=256).contains(&output.retired.entries.len()));
        batches += 1;
        wakes = gc_timers(output.effects);
        assert!(wakes.len() <= 1);
        m.inner.idle.check(&m.inner.entries);
    }
    assert!(batches > 1);
    let stats = m.inner.stats();
    assert_eq!(
        (stats.entries, stats.expirations, stats.evictions),
        (0, 1024, 0)
    );
}

#[test]
fn capacity_never_evicts_a_writer_or_an_unpolled_waiter() {
    for policy in [
        CancellationPolicy::KeepRunning,
        CancellationPolicy::CancelWhenUnused,
    ] {
        let mut m = Machine::new();
        m.inner = Inner::configured(QueryOptions::default(), policy, Some(0));
        let k = key("busy");
        let writer = m.mutate_begin(&k, Some(4));
        assert_eq!(m.data_u32(&k), Some(4));
        assert_eq!(m.inner.stats().idle_entries, 0);
        let out = m.read(&k, ReadPolicy::EnsureFresh);
        let ReadOutcome::Wait {
            waiter: Some(lease),
            rx,
            ..
        } = out.outcome
        else {
            panic!("waiter must pin the entry")
        };
        m.handle(Event::MutateEnd {
            token: writer,
            result: MutationResult::Write(CacheWrite::Replace(val(7))),
            revalidate: false,
        });
        m.mutate_set(&key("extra"), 0);
        assert_eq!(m.data_u32(&k), Some(7));
        assert_eq!(m.inner.stats().entries, 1);
        drop(rx);
        m.handle(Event::WaiterDropped(lease));
        assert_eq!(m.inner.stats().evictions, 2);
        assert_eq!(m.inner.stats().entries, 0);
        m.inner.idle.check(&m.inner.entries);
    }
}

#[test]
fn evicted_deadlines_cannot_collect_reinserted_keys() {
    let mut m = Machine::new();
    m.inner.idle = IdleQueue::new(Some(1));
    let k = key("old");
    let (at, wake) = gc_timers(m.mutate_set(&k, 1).effects).pop().unwrap();
    m.advance(Duration::from_secs(10));
    m.mutate_set(&key("other"), 2);
    m.mutate_set(&k, 3);
    m.now = at;
    let (next, token) = gc_timers(m.handle(Event::TimerFired(wake)).effects)
        .pop()
        .unwrap();
    assert_eq!(m.data_u32(&k), Some(3));
    assert_eq!(next, at + Duration::from_secs(10));
    m.now = next;
    m.handle(Event::TimerFired(token));
    assert_eq!(m.inner.stats().entries, 0);
    assert_eq!(m.inner.stats().evictions, 2);
    assert_eq!(m.inner.stats().expirations, 1);
}

#[test]
fn idle_invalidation_skips_notifications_but_still_requires_a_fresh_read() {
    let mut m = Machine::new();
    let k = key("quiet");
    m.mutate_set(&k, 1);
    let out = m.handle(Event::Invalidate(Invalidation::Exact(k.clone())));
    assert!(out.effects.is_empty());
    assert!(m.entry(&k).is_stale(Duration::MAX, m.now));
    let out = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(start_fetch_seqs(&out.effects), [2]);
}
