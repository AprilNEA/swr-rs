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

    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(7));
    assert_eq!(e.data_seq, 2);
    assert!(e.inflight.is_none());
}

/// Invalidate discards the flight and refetches; the old response is
/// dropped, the new one lands.
#[test]
fn out_of_order_after_invalidate() {
    let mut m = Machine::new();
    let k = key("a");
    let (_, out) = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let out = m.handle(Event::Invalidate(Invalidation::Prefix(vec![Segment::Str(
        "a".into(),
    )])));
    // discard_flight consumed seq 2; the refetch is seq 3.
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
    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(20));
    assert!(e.invalidated_at.is_none());
    assert!(e.inflight.is_none());
}

/// A local write between the optimistic write and the failed commit wins;
/// no rollback.
#[test]
fn rollback_collision() {
    let mut m = Machine::new();
    let k = key("a");
    let (token, _) = m.mutate_begin(&k, Some(1));
    assert_eq!(token.seq, 1);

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

    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(5), "later write wins; no rollback");
    assert_eq!(e.data_seq, 2);
    assert!(
        e.error.is_none(),
        "a superseded failure did not publish an error"
    );
    assert!(e.optimistic.is_none());
    assert_eq!(e.mutation_active, 0);
}

/// Failed mutation rolls the optimistic write back to the snapshot
/// (data, error, `data_seq`, `updated_at`).
#[test]
fn normal_rollback() {
    let mut m = Machine::new();
    let k = key("a");
    m.mutate_set(&k, 1);
    let t0 = m.entry(&k).updated_at;
    m.advance(Duration::from_secs(1));

    let (token, _) = m.mutate_begin(&k, Some(9));
    assert_eq!(m.data_u32(&k), Some(9), "optimistic value visible");
    assert_eq!(m.entry(&k).data.as_ref().map(as_u32), Some(1));
    assert_eq!(
        m.entry(&k).data_seq,
        1,
        "optimism never advances the committed sequence"
    );
    assert_eq!(
        m.entry(&k).updated_at,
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

    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(1), "rolled back");
    assert_eq!(e.data_seq, 1);
    assert!(e.error.is_none(), "prev_error restored");
    assert_eq!(e.updated_at, t0);
    assert_eq!(e.mutation_active, 0);
}

/// An active mutation vetoes fetch commits; populate writes the result and
/// the closing revalidation starts a fresh fetch.
#[test]
fn mutation_blocks_commit_then_populates() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let (token, _) = m.mutate_begin(&k, None);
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
    assert_eq!(m.entry(&k).inflight, Some(fetches[0]));
}

/// Prefix invalidation crosses value types; active entries refetch,
/// idle ones stay marked.
#[test]
fn prefix_invalidation_across_types() {
    let mut m = Machine::new();
    let ka = QueryKey::new::<u32, String>(("user", 1u64));
    let kb = QueryKey::new::<String, String>(("user", 2u64));

    let (_, out) = m.subscribe(&ka, QueryOptions::default());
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
    assert!(ea.inflight.is_some(), "active entry refetching");
    assert!(
        ea.invalidated_at.is_none(),
        "refetch converges the invalidation"
    );
    let eb = m.entry(&kb);
    assert!(eb.invalidated_at.is_some(), "idle entry stays marked");
    assert!(eb.inflight.is_none());
}
