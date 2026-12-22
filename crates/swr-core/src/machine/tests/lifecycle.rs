use super::*;

#[test]
fn gc_hits_reuse_one_wake_and_preserve_the_last_touch_deadline() {
    let mut m = Machine::new();
    let k = key("hot");
    let (wake, token) = gc_timers(m.mutate_set(&k, 7).effects).pop().unwrap();
    for _ in 0..100 {
        m.advance(Duration::from_secs(1));
        let hit = m.read(&k, ReadPolicy::CacheOnly);
        assert!(ready_snapshot(&hit).data.is_some());
        assert!(hit.effects.is_empty(), "a later deadline needs no new task");
    }
    let deadline = m.now + QueryOptions::default().gc_time;
    m.now = wake;
    let mut timers = gc_timers(m.handle(Event::TimerFired(token)).effects);
    assert_eq!(m.data_u32(&k), Some(7));
    assert_eq!(timers.len(), 1);
    let (at, token) = timers.pop().unwrap();
    assert_eq!(at, deadline, "wait only for the remaining time");
    m.now = at;
    m.handle(Event::TimerFired(token));
    assert!(!m.inner.entries.contains_key(&k));
}

#[test]
fn shorter_then_unbounded_gc_revokes_both_pending_wakes() {
    let mut m = Machine::new();
    let k = key("reschedule");
    let (late, first) = gc_timers(m.mutate_set(&k, 7).effects).pop().unwrap();
    let touch = |gc_time| Read {
        policy: ReadPolicy::CacheOnly,
        query: registration(
            &k,
            QueryOptions {
                gc_time,
                ..QueryOptions::default()
            },
        ),
    };
    let short = Duration::from_secs(5);
    assert!(gc_timers(m.handle(touch(short)).effects).is_empty());
    let mut second = first.clone();
    let (early, mut cancel) = m.inner.resume_gc(&mut second).unwrap();
    assert_eq!(early, m.now + short);
    assert!(gc_timers(m.handle(touch(Duration::MAX)).effects).is_empty());
    assert!(
        cancel
            .try_recv()
            .is_err_and(|e| e == tokio::sync::oneshot::error::TryRecvError::Closed)
    );
    assert!(m.inner.resume_gc(&mut second).is_none());
    // Even a callback that beat cancellation cannot collect the entry.
    for (at, token) in [(early, second), (late, first)] {
        m.now = at;
        assert!(m.handle(Event::TimerFired(token)).effects.is_empty());
        assert_eq!(m.data_u32(&k), Some(7));
    }
}

/// A new subscription revokes the idle deadline before the GC wake.
#[test]
fn gc_generation() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.mutate_set(&k, 1);
    assert_eq!(gc_timers(out.effects).len(), 1, "idle entry schedules GC");

    let sub = m.subscribe(&k, QueryOptions::default()).outcome.sub_id;
    let out = m.unsubscribe(&k, sub);
    let gc = gc_timers(out.effects);
    assert_eq!(gc.len(), 1);
    let (at, token) = gc.into_iter().next().unwrap();
    assert_eq!(at, m.now + Duration::from_secs(300), "default gc_time");

    m.subscribe(&k, QueryOptions::default());
    let out = m.handle(Event::TimerFired(token));
    assert!(out.effects.is_empty());
    assert!(
        m.inner.entries.contains_key(&k),
        "stale timer ignored; entry alive"
    );
}

/// An in-flight request defers GC scheduling until its commit lands.
#[test]
fn gc_deferred_by_inflight() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.subscribe(&k, QueryOptions::default());
    let sub = out.outcome.sub_id;
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let out = m.unsubscribe(&k, sub);
    assert!(gc_timers(out.effects).is_empty(), "inflight defers GC");

    let out = m.commit_ok(&k, 1, 10);
    assert_eq!(gc_timers(out.effects).len(), 1, "GC scheduled after commit");
}

/// Refresh interval aggregates to the min; the generation fences stale
/// timers after all subscribers leave.
#[test]
fn refresh_lifecycle() {
    let mut m = Machine::new();
    let k = key("a");
    let five = QueryOptions {
        refresh_interval: Some(Duration::from_secs(5)),
        ..QueryOptions::default()
    };
    let ten = QueryOptions {
        refresh_interval: Some(Duration::from_secs(10)),
        ..QueryOptions::default()
    };

    let out = m.subscribe(&k, five);
    let sub_a = out.outcome.sub_id;
    let rf = refresh_timers(out.effects);
    assert_eq!(rf.len(), 1);
    assert_eq!(rf[0].0, m.now + Duration::from_secs(5));

    let out = m.subscribe(&k, ten);
    let sub_b = out.outcome.sub_id;
    let rf = refresh_timers(out.effects);
    assert!(rf.is_empty(), "unchanged minimum keeps its pending timer");

    let out = m.unsubscribe(&k, sub_a);
    let rf = refresh_timers(out.effects);
    assert_eq!(rf.len(), 1);
    assert_eq!(
        rf[0].0,
        m.now + Duration::from_secs(10),
        "remaining subscriber's interval"
    );
    let (_, token) = rf.into_iter().next().unwrap();

    let out = m.unsubscribe(&k, sub_b);
    assert!(
        refresh_timers(out.effects).is_empty(),
        "no subscribers, no reschedule"
    );

    let out = m.handle(Event::TimerFired(token));
    assert!(
        out.effects.is_empty(),
        "stale refresh timer fenced by generation"
    );
}

/// Broadcasts only disturb active, stale, idle entries.
#[test]
fn broadcast_targets() {
    let mut m = Machine::new();
    let ka = key("fresh");
    let kb = key("unsubscribed");
    let kc = key("mutating");
    let kd = key("stale");

    let long_stale = QueryOptions {
        stale_time: Duration::from_secs(100),
        ..QueryOptions::default()
    };
    m.subscribe(&ka, long_stale);
    m.commit_ok(&ka, 1, 1);

    m.read(&kb, ReadPolicy::StaleWhileRevalidate);
    m.commit_ok(&kb, 1, 2);

    m.subscribe(&kc, QueryOptions::default());
    m.commit_ok(&kc, 1, 3);
    m.mutate_begin(&kc, None);

    m.subscribe(&kd, QueryOptions::default());
    m.commit_ok(&kd, 1, 4);

    m.advance(Duration::from_secs(3));
    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Focus,
    });
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "only the stale active entry"
    );
    assert!(m.snapshot(&ka).inflight.is_none(), "fresh entry untouched");
    assert!(
        m.snapshot(&kb).inflight.is_none(),
        "unsubscribed entry untouched"
    );
    assert!(
        m.snapshot(&kc).inflight.is_none(),
        "mutating entry untouched"
    );
    assert!(
        m.snapshot(&kd).inflight.is_some(),
        "stale active entry refetches"
    );
}

#[test]
fn bulk_events_publish_once_per_key_even_when_invalidation_also_starts_a_fetch() {
    let mut m = Machine::new();
    m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
    let keys: Vec<_> = (0..128_u64)
        .map(|n| QueryKey::new::<u32, String>(("group", n)))
        .collect();
    for k in &keys {
        m.subscribe(k, QueryOptions::default());
        m.commit_ok(k, 1, 1);
    }
    m.advance(Duration::from_secs(5));
    for event in [
        Event::Broadcast {
            ev: SwrEvent::Online,
        },
        Event::Invalidate(Invalidation::Prefix(vec![Segment::Str("group".into())])),
    ] {
        let before: Vec<_> = keys.iter().map(|k| m.snapshot(k).version).collect();
        let out = m.handle(event);
        assert_eq!(notify_count(&out.effects), keys.len());
        assert_eq!(start_fetch_seqs(&out.effects).len(), keys.len());
        for (k, mut version) in keys.iter().zip(before) {
            assert_eq!(m.snapshot(k).version, version.advance());
        }
    }
}

/// Focus revalidation is throttled per entry; online events and
/// window expiry are not affected.
#[test]
fn focus_throttle() {
    let mut m = Machine::new();
    let k = key("a");
    let eager = QueryOptions {
        stale_time: Duration::ZERO,
        focus_throttle: Duration::from_secs(5),
        ..QueryOptions::default()
    };
    m.subscribe(&k, eager);
    m.commit_ok(&k, 1, 1);

    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Focus,
    });
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "first focus revalidates"
    );
    m.commit_ok(&k, 2, 2);

    m.advance(Duration::from_secs(1));
    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Focus,
    });
    assert!(
        start_fetch_seqs(&out.effects).is_empty(),
        "focus throttled inside the window even though the entry is stale"
    );

    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Online,
    });
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "online is not throttled"
    );
    m.commit_ok(&k, 3, 3);

    m.advance(Duration::from_secs(5));
    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Focus,
    });
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "throttle window expired"
    );
}

/// `QueryOptions::immutable()`: fresh forever, deaf to broadcasts, but manual
/// revalidation still works.
#[test]
fn immutable_options() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.subscribe(&k, QueryOptions::immutable());
    assert_eq!(
        start_fetch_seqs(&out.effects),
        [1],
        "first load still happens"
    );
    m.commit_ok(&k, 1, 1);

    m.advance(Duration::from_secs(60 * 60 * 24 * 365));
    let out = m.handle(Read {
        policy: ReadPolicy::StaleWhileRevalidate,
        query: Registration {
            key: k.clone(),
            fetcher: Some(test_fetcher()),
            compare: None,
            opts: QueryOptions::immutable(),
        },
    });
    assert!(
        start_fetch_seqs(&out.effects).is_empty(),
        "never stale by time"
    );
    assert_eq!(as_u32(ready_snapshot(&out).data.as_ref().expect("data")), 1);

    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Focus,
    });
    assert!(start_fetch_seqs(&out.effects).is_empty(), "focus ignored");
    let out = m.handle(Event::Broadcast {
        ev: SwrEvent::Online,
    });
    assert!(start_fetch_seqs(&out.effects).is_empty(), "online ignored");

    let out = m.handle(Revalidate(k.clone()));
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "manual revalidate works"
    );
}

/// After GC removal and rebuild, a commit from the previous
/// incarnation is fenced even when its seq aliases the new flight's seq.
#[test]
fn cross_incarnation_commit_is_fenced() {
    let mut m = Machine::new();
    let k = key("a");

    // Incarnation A: start flight seq 1, then a local write discards it —
    // the fetch task keeps running detached.
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1]);
    let old_incarnation = m.entry(&k).incarnation;
    let out = m.mutate_set(&k, 7);
    // Entry is quiescent now; GC fires and removes it.
    let (_, token) = gc_timers(out.effects).pop().unwrap();
    m.advance(Duration::from_secs(301));
    m.handle(Event::TimerFired(token));
    assert!(!m.inner.entries.contains_key(&k), "entry collected");

    // Incarnation B: rebuilt entry restarts its seq space at 1.
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1], "seq space restarted");
    let new_incarnation = m.entry(&k).incarnation;
    assert_ne!(old_incarnation, new_incarnation);

    // The old incarnation's flight commits with the aliasing seq: fenced.
    for result in [Ok(val(111)), Err(err("late failure"))] {
        let out = m.finish(
            Flight {
                entry: EntryId {
                    key: k.clone(),
                    incarnation: old_incarnation,
                },
                seq: Sequence(1),
            },
            result,
        );
        assert!(out.effects.is_empty(), "cross-incarnation commit dropped");
        assert_eq!(m.data_u32(&k), None, "stale value must not land");
        assert!(m.snapshot(&k).error.is_none());
        assert_eq!(m.snapshot(&k).inflight, Some(1));
    }

    // The new incarnation's own commit applies normally.
    m.commit_ok(&k, 1, 222);
    assert_eq!(m.data_u32(&k), Some(222));
}

/// Removing the faster poller can leave an interval but no representable deadline.
#[test]
fn overflowing_refresh_deadline_revokes_previous_timer() {
    let mut m = Machine::new();
    let k = key("overflow");
    m.mutate_set(&k, 7);
    let poll = m.subscribe(
        &k,
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(1)),
            ..QueryOptions::immutable()
        },
    );
    let (at, token) = refresh_timers(poll.effects).pop().unwrap();
    let slow = m.subscribe(
        &k,
        QueryOptions {
            refresh_interval: Some(Duration::MAX),
            ..QueryOptions::immutable()
        },
    );
    assert!(refresh_timers(slow.effects).is_empty());
    let out = m.unsubscribe(&k, poll.outcome.sub_id);
    assert!(refresh_timers(out.effects).is_empty());
    m.now = at;
    assert!(m.handle(Event::TimerFired(token)).effects.is_empty());
    assert!(m.snapshot(&k).inflight.is_none());
}

/// Faster subscriber churn must not revoke a wake that is already due.
#[test]
fn due_refresh_survives_faster_churn_and_fences_duplicate_callbacks() {
    let mut m = Machine::new();
    let k = key("due");
    m.mutate_set(&k, 7);
    let resident = m.subscribe(
        &k,
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..QueryOptions::immutable()
        },
    );
    let (_, token) = refresh_timers(resident.effects).pop().unwrap();
    m.advance(Duration::from_secs(6));
    for seconds in [1, 2, 3, 4] {
        let fast = m.subscribe(
            &k,
            QueryOptions {
                refresh_interval: Some(Duration::from_secs(seconds)),
                ..QueryOptions::immutable()
            },
        );
        assert!(refresh_timers(fast.effects).is_empty());
        let out = m.unsubscribe(&k, fast.outcome.sub_id);
        assert!(refresh_timers(out.effects).is_empty());
    }
    let duplicate = token.clone();
    let out = m.handle(Event::TimerFired(duplicate));
    assert_eq!(start_fetch_seqs(&out.effects).len(), 1);
    let (next, _) = refresh_timers(out.effects).pop().unwrap();
    assert_eq!(next, m.now + Duration::from_secs(5));
    assert!(m.handle(Event::TimerFired(token)).effects.is_empty());
}

/// Interval changes use the original anchor, including an overdue shortening.
#[test]
fn refresh_changes_recompute_from_the_anchor_not_subscription_time() {
    let mut m = Machine::new();
    let k = key("anchor");
    m.mutate_set(&k, 7);
    let anchor = m.now;
    let resident = m.subscribe(
        &k,
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(10)),
            ..QueryOptions::immutable()
        },
    );
    let (_, old) = refresh_timers(resident.effects).pop().unwrap();
    m.advance(Duration::from_secs(6));
    let fast = m.subscribe(
        &k,
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..QueryOptions::immutable()
        },
    );
    let (at, due) = refresh_timers(fast.effects).pop().unwrap();
    assert_eq!(at, anchor + Duration::from_secs(5));
    assert!(m.inner.abandon_timer(&old).is_none());
    assert!(m.handle(Event::TimerFired(old)).effects.is_empty());
    let out = m.handle(Event::TimerFired(due));
    assert_eq!(start_fetch_seqs(&out.effects).len(), 1);
}

/// An accepted completion restarts polling, while rejected commits do not.
#[test]
fn only_valid_completions_restart_refresh() {
    for success in [false, true] {
        let mut m = Machine::new();
        let k = key("completion");
        let out = m.subscribe(
            &k,
            QueryOptions {
                refresh_interval: Some(Duration::from_secs(5)),
                ..QueryOptions::immutable()
            },
        );
        let (_, old) = refresh_timers(out.effects).pop().unwrap();
        m.advance(Duration::from_secs(2));
        assert!(m.commit_ok(&k, 99, 0).effects.is_empty());
        let out = if success {
            m.commit_ok(&k, 1, 7)
        } else {
            m.commit_err(&k, 1, "failed")
        };
        let (at, _) = refresh_timers(out.effects).pop().unwrap();
        assert_eq!(at, m.now + Duration::from_secs(5));
        m.advance(Duration::from_secs(3));
        assert!(m.handle(Event::TimerFired(old)).effects.is_empty());
    }
}
