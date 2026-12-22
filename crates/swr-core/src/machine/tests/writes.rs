use super::*;

/// A local write interrupts the flight; the late commit is dropped.
#[test]
fn mutate_interrupts_inflight() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(wait_target(&out), 1);
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    m.mutate_set(&k, 7);
    let out = m.commit_ok(&k, 1, 9);
    assert!(out.effects.is_empty(), "dropped commit has no effects");

    let e = m.snapshot(&k);
    assert_eq!(m.data_u32(&k), Some(7));
    assert_eq!(e.data_seq, 2);
    assert!(e.inflight.is_none());
}

/// The original ticket is obsolete, but the subscription still needs data.
#[test]
fn interrupted_load_recovers_unless_the_winner_supplies_fresh_data() {
    for initial in [None, Some(5)] {
        for result in [
            MutationResult::Failed {
                error: None,
                rollback: true,
            },
            MutationResult::Write(CacheWrite::KeepCommitted),
            MutationResult::Write(CacheWrite::Invalidate),
            MutationResult::Write(CacheWrite::Replace(val(8))),
        ] {
            let mut m = Machine::new();
            let k = key("interrupted");
            if let Some(value) = initial {
                m.mutate_set(&k, value);
                m.handle(Event::Invalidate(Invalidation::Exact(k.clone())));
            }
            m.subscribe(&k, QueryOptions::immutable());
            let old = m.snapshot(&k).inflight.unwrap();
            let token = m.mutate_begin(&k, Some(7));
            let replaced = matches!(result, MutationResult::Write(CacheWrite::Replace(_)));
            let out = m.handle(Event::MutateEnd {
                token,
                result,
                revalidate: false,
            });
            assert_eq!(notify_count(&out.effects), 1);
            let loads = start_fetch_seqs(&out.effects);
            if replaced {
                assert!(loads.is_empty());
                assert_eq!(m.data_u32(&k), Some(8));
            } else {
                assert_eq!(loads.len(), 1);
                assert_eq!(m.data_u32(&k), initial);
                assert_eq!(wait_target(&m.read(&k, ReadPolicy::EnsureFresh)), loads[0]);
                m.commit_ok(&k, loads[0], 99);
                assert_eq!(m.data_u32(&k), Some(99));
            }
            assert!(m.commit_ok(&k, old, 77).effects.is_empty());
            assert!(!m.entry(&k).is_invalidated());
        }
    }
}

#[test]
fn failed_refresh_does_not_make_invalidated_data_fresh_again() {
    let mut m = Machine::new();
    let k = key("retry");
    m.mutate_set(&k, 5);
    m.subscribe(&k, QueryOptions::immutable());
    m.handle(Event::Invalidate(Invalidation::Exact(k.clone())));
    let flight = m.snapshot(&k).inflight.unwrap();
    m.commit_err(&k, flight, "offline");
    assert_eq!(m.data_u32(&k), Some(5));
    assert!(m.snapshot(&k).error.is_some());
    let retry = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(start_fetch_seqs(&retry.effects), [wait_target(&retry)]);
}

/// Invalidate discards the flight and refetches; the old response is
/// dropped, the new one lands.
#[test]
fn out_of_order_after_invalidate() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let out = m.handle(Event::Invalidate(Invalidation::Prefix(vec![Segment::Str(
        "a".into(),
    )])));
    // Superseding the flight consumed seq 2; the refetch is seq 3.
    assert_eq!(start_fetch_seqs(&out.effects), [3]);
    assert_eq!(
        notify_count(&out.effects),
        1,
        "notifies merge within a batch"
    );

    let out = m.commit_ok(&k, 1, 10);
    assert!(out.effects.is_empty(), "stale response dropped");
    assert_eq!(m.data_u32(&k), None);

    m.commit_ok(&k, 3, 20);
    let e = m.snapshot(&k);
    assert_eq!(m.data_u32(&k), Some(20));
    assert!(!m.entry(&k).is_invalidated());
    assert!(e.inflight.is_none());
}

/// A local write between the optimistic write and the failed commit wins;
/// no rollback.
#[test]
fn rollback_collision() {
    let mut m = Machine::new();
    let k = key("a");
    let token = m.mutate_begin(&k, Some(1));
    assert_eq!(token.seq, Sequence(1));

    m.mutate_set(&k, 5);
    let out = m.handle(Event::MutateEnd {
        token,
        result: MutationResult::Failed {
            error: Some(err("boom")),
            rollback: true,
        },
        revalidate: false,
    });
    assert_eq!(notify_count(&out.effects), 1);

    let e = m.snapshot(&k);
    assert_eq!(m.data_u32(&k), Some(5), "later write wins; no rollback");
    assert_eq!(e.data_seq, 2);
    assert!(
        e.error.is_none(),
        "a superseded failure did not publish an error"
    );
    assert!(!e.is_optimistic);
    assert!(!e.is_mutating);
}

/// Failed mutation rolls the optimistic write back to the snapshot
/// (data, error, `data_seq`, `updated_at`).
#[test]
fn normal_rollback() {
    let mut m = Machine::new();
    let k = key("a");
    m.mutate_set(&k, 1);
    let t0 = m.snapshot(&k).updated_at;
    m.advance(Duration::from_secs(1));

    let token = m.mutate_begin(&k, Some(9));
    assert_eq!(m.data_u32(&k), Some(9), "optimistic value visible");
    assert_eq!(m.entry(&k).content.data().map(as_u32), Some(1));
    assert_eq!(
        m.snapshot(&k).data_seq,
        1,
        "optimism never advances the committed sequence"
    );
    assert_eq!(
        m.snapshot(&k).updated_at,
        t0,
        "optimistic write keeps updated_at"
    );

    let out = m.handle(Event::MutateEnd {
        token,
        result: MutationResult::Failed {
            error: Some(err("boom")),
            rollback: true,
        },
        revalidate: false,
    });
    assert_eq!(notify_count(&out.effects), 1);

    let e = m.snapshot(&k);
    assert_eq!(m.data_u32(&k), Some(1), "rolled back");
    assert_eq!(e.data_seq, 1);
    assert!(e.error.is_none(), "prev_error restored");
    assert_eq!(e.updated_at, t0);
    assert!(!e.is_mutating);
}

/// An active mutation vetoes fetch commits; populate writes the result and
/// the closing revalidation starts a fresh fetch.
#[test]
fn mutation_blocks_commit_then_populates() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let token = m.mutate_begin(&k, None);
    let out = m.commit_ok(&k, 1, 10);
    assert!(out.effects.is_empty(), "commit during mutation dropped");
    assert_eq!(m.data_u32(&k), None);

    let out = m.handle(Event::MutateEnd {
        token,
        result: MutationResult::Write(CacheWrite::Replace(val(42))),
        revalidate: true,
    });
    assert_eq!(m.data_u32(&k), Some(42));
    let fetches = start_fetch_seqs(&out.effects);
    assert_eq!(fetches.len(), 1, "closing revalidation starts one fetch");
    assert_eq!(m.snapshot(&k).inflight, Some(fetches[0]));
}

/// Prefix invalidation crosses value types; active entries refetch,
/// idle ones stay marked.
#[test]
fn prefix_invalidation_across_types() {
    let mut m = Machine::new();
    let ka = QueryKey::new::<u32, String>(("user", 1u64));
    let kb = QueryKey::new::<String, String>(("user", 2u64));

    let out = m.subscribe(&ka, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [1]);
    m.handle(Event::MutateSet {
        key: kb.clone(),
        value: Arc::new("hello".to_string()),
    });

    let out = m.handle(Event::Invalidate(Invalidation::Prefix(vec![Segment::Str(
        "user".into(),
    )])));
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "only the active entry refetches"
    );

    let ea = m.entry(&ka);
    assert!(ea.inflight().is_some(), "active entry refetching");
    assert!(
        ea.is_invalidated(),
        "starting a read does not establish freshness"
    );
    let eb = m.entry(&kb);
    assert!(eb.is_invalidated(), "idle entry stays marked");
    assert!(eb.inflight().is_none());
}

#[test]
fn prefix_hint_never_substitutes_for_structural_matching() {
    let segments = [
        Segment::Str("日本".into()),
        Segment::Str("日本語".into()),
        Segment::Bytes("日本".as_bytes().into()),
        Segment::I64(1),
        Segment::U64(1),
        Segment::Bool(true),
    ];
    let mut paths = vec![Vec::new()];
    for first in segments {
        paths.push(vec![first.clone()]);
        paths.push(vec![first.clone(), Segment::U64(1)]);
        paths.push(vec![first, Segment::U64(2)]);
    }
    for prefix in &paths {
        let mut m = Machine::new();
        for path in &paths {
            let k = QueryKey::new::<u32, String>(path.clone());
            m.mutate_set(&k, 1);
            if let Some(first) = prefix.first() {
                // Simulate a collision, including for an empty key.
                if !path.starts_with(prefix) {
                    m.inner.entries.get_mut(&k).unwrap().prefix_hint = write::PrefixHint::of(first);
                }
            }
        }
        m.handle(Event::Invalidate(Invalidation::Prefix(prefix.clone())));
        for (k, entry) in &m.inner.entries {
            assert_eq!(entry.is_invalidated(), k.segments().starts_with(prefix));
        }
    }
}

#[test]
fn set_only_publishes_a_snapshot_if_the_entry_survives_capacity() {
    for limit in [None, Some(0), Some(1)] {
        let mut m = Machine::new();
        m.inner.idle = IdleQueue::new(limit);
        let k = key("set");
        let out = m.mutate_set(&k, 7);
        assert_eq!(notify_count(&out.effects), usize::from(limit != Some(0)));
        assert_eq!(m.inner.peek(&k).is_some(), limit != Some(0));
        let _watch = m.subscribe(&k, QueryOptions::immutable());
        assert_eq!(notify_count(&m.mutate_set(&k, 8).effects), 1);
        assert_eq!(m.data_u32(&k), Some(8));
    }
}

/// A mark superseded by a newer writer is different from one made during it.
/// The older writer, exiting last, must honor the winner's decision.
#[test]
fn invalidation_is_relative_to_the_latest_writer() {
    for during in [false, true] {
        let mut m = Machine::new();
        let k = key("write");
        m.mutate_set(&k, 1);
        m.subscribe(&k, QueryOptions::immutable());
        let older = m.mutate_begin(&k, Some(2));
        if !during {
            m.handle(Event::Invalidate(Invalidation::Exact(k.clone())));
        }
        let winner = m.mutate_begin(&k, Some(3));
        if during {
            m.handle(Event::Invalidate(Invalidation::Exact(k.clone())));
        }
        let out = m.handle(Event::MutateEnd {
            token: winner,
            result: MutationResult::Write(CacheWrite::Replace(val(4))),
            revalidate: false,
        });
        assert_eq!(start_fetch_seqs(&out.effects), []);
        assert!(m.snapshot(&k).is_mutating);
        assert_eq!(m.entry(&k).is_invalidated(), during);
        let out = m.handle(Event::MutateEnd {
            token: older,
            result: MutationResult::Write(CacheWrite::Replace(val(5))),
            revalidate: true,
        });
        assert_eq!(m.data_u32(&k), Some(4));
        assert_eq!(start_fetch_seqs(&out.effects).len(), usize::from(during));
        assert!(!m.snapshot(&k).is_mutating);
    }
}

#[test]
fn set_revokes_queued_revalidation_without_releasing_old_writers() {
    let mut m = Machine::new();
    let k = key("write");
    m.mutate_set(&k, 1);
    m.subscribe(&k, QueryOptions::immutable());
    let older = m.mutate_begin(&k, None);
    let winner = m.mutate_begin(&k, Some(2));
    m.handle(Event::MutateEnd {
        token: winner,
        result: MutationResult::Write(CacheWrite::Invalidate),
        revalidate: true,
    });
    m.mutate_set(&k, 3);
    assert!(m.snapshot(&k).is_mutating);
    assert!(m.snapshot(&k).inflight.is_none());
    let out = m.handle(Event::MutateEnd {
        token: older,
        result: MutationResult::Failed {
            error: Some(err("late")),
            rollback: true,
        },
        revalidate: true,
    });
    assert_eq!(start_fetch_seqs(&out.effects), []);
    assert_eq!(m.data_u32(&k), Some(3));
    assert!(!m.entry(&k).is_invalidated());
    assert!(!m.snapshot(&k).is_mutating);
    assert!(m.snapshot(&k).error.is_none());
}
