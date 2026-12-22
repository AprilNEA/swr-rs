use super::*;

/// A failed fetch keeps old data and `updated_at`; the error slots in beside the
/// data, with a single merged notify.
#[test]
fn commit_err_keeps_data() {
    let mut m = Machine::new();
    let k = key("a");
    m.read(&k, ReadPolicy::StaleWhileRevalidate);
    m.commit_ok(&k, 1, 10);
    let t0 = m.entry(&k).updated_at;

    m.advance(Duration::from_secs(3));
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [2]);

    let out = m.commit_err(&k, 2, "boom");
    assert_eq!(notify_count(&out.effects), 1);
    assert_eq!(start_fetch_seqs(&out.effects), []);

    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(10), "data untouched");
    assert_eq!(e.updated_at, t0, "updated_at untouched");
    assert!(e.error.is_some());
    assert_eq!(e.error_seq, 2);
    assert!(e.inflight.is_none());
}

/// Concurrent reads deduplicate onto one flight and share the target seq.
#[test]
fn dedup_two_reads() {
    let mut m = Machine::new();
    let k = key("a");
    let out1 = m.read(&k, ReadPolicy::EnsureFresh);
    assert_eq!(start_fetch_seqs(&out1.effects), [1]);

    let out2 = m.read(&k, ReadPolicy::EnsureFresh);
    assert!(
        start_fetch_seqs(&out2.effects).is_empty(),
        "no second fetch"
    );
    assert_eq!(wait_target(&out1), wait_target(&out2));
}

/// `StartFetch` precedes `Notify` and same-key notifies merge.
#[test]
fn effect_order_and_merge() {
    let mut m = Machine::new();
    let k = key("a");
    m.mutate_set(&k, 1);
    m.read(&k, ReadPolicy::StaleWhileRevalidate); // store a fetcher

    let (token, _) = m.mutate_begin(&k, Some(2));
    // Err + rollback + revalidate: error write, rollback, is_mutating flip and
    // fetch start all in one batch.
    let out = m.handle(Event::MutateEnd {
        token,
        result: MutationResult::Failed {
            error: Some(err("boom")),
            rollback: true,
        },
        revalidate: true,
    });
    assert_eq!(notify_count(&out.effects), 1, "one merged notify per batch");
    let fetch_idx = out
        .effects
        .iter()
        .position(|e| matches!(e, Effect::StartFetch { .. }))
        .expect("revalidation fetch");
    let notify_idx = out
        .effects
        .iter()
        .position(|e| matches!(e, Effect::Notify { .. }))
        .expect("notify");
    assert!(fetch_idx < notify_idx, "StartFetch precedes Notify");
}

/// A stale SWR read returns the old value immediately plus exactly one
/// background fetch.
#[test]
fn stale_read_returns_old_value() {
    let mut m = Machine::new();
    let k = key("a");
    m.read(&k, ReadPolicy::StaleWhileRevalidate);
    m.commit_ok(&k, 1, 10);

    m.advance(Duration::from_secs(3));
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    let snap = ready_snapshot(&out);
    assert_eq!(as_u32(snap.data.as_ref().expect("stale data returned")), 10);
    assert_eq!(
        snap.inflight,
        Some(2),
        "snapshot reflects the started refresh"
    );
    assert_eq!(start_fetch_seqs(&out.effects), [2]);
    assert_eq!(notify_count(&out.effects), 1);

    // A second stale read while the refresh flies does not duplicate it.
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), []);
    assert_eq!(
        as_u32(ready_snapshot(&out).data.as_ref().expect("data")),
        10
    );
}

/// An equal commit keeps the stored `Arc` while seq,
/// `updated_at`, and the notify all advance; an unequal commit replaces it.
#[test]
fn structural_sharing_keeps_the_arc_on_equal_commits() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.handle(Event::Subscribe(Registration {
        key: k.clone(),
        fetcher: Some(test_fetcher()),
        compare: Some(erased_eq::<u32>()),
        opts: QueryOptions {
            stale_time: Duration::ZERO,
            ..QueryOptions::default()
        },
    }));
    assert_eq!(start_fetch_seqs(&out.effects), [1]);
    m.commit_ok(&k, 1, 5);
    let first = m.entry(&k).data.clone().expect("data");
    let first_at = m.entry(&k).updated_at;

    m.advance(Duration::from_secs(1));
    let out = m.handle(Event::RevalidateRequested { key: k.clone() });
    assert_eq!(start_fetch_seqs(&out.effects), [2]);
    let out = m.commit_ok(&k, 2, 5); // equal content
    assert_eq!(notify_count(&out.effects), 1, "equal commits still notify");

    let e = m.entry(&k);
    assert!(
        Arc::ptr_eq(&first, e.data.as_ref().expect("data")),
        "old Arc kept on equal commit"
    );
    assert_eq!(e.data_seq, 2, "seq advances regardless");
    assert_ne!(e.updated_at, first_at, "freshness renewed regardless");

    // (c) an unequal commit replaces the value as usual.
    m.handle(Event::RevalidateRequested { key: k.clone() });
    m.commit_ok(&k, 3, 6);
    let e = m.entry(&k);
    assert!(!Arc::ptr_eq(&first, e.data.as_ref().expect("data")));
    assert_eq!(m.data_u32(&k), Some(6));
    assert_eq!(e.data_seq, 3);
}

/// Without a comparator, equal commits replace the `Arc` exactly as
/// before — no behavior change for existing callers.
#[test]
fn no_comparator_replaces_the_arc() {
    let mut m = Machine::new();
    let k = key("a");
    m.subscribe(
        &k,
        QueryOptions {
            stale_time: Duration::ZERO,
            ..QueryOptions::default()
        },
    );
    m.commit_ok(&k, 1, 5);
    let first = m.entry(&k).data.clone().expect("data");

    m.handle(Event::RevalidateRequested { key: k.clone() });
    m.commit_ok(&k, 2, 5); // equal content, no comparator
    let e = m.entry(&k);
    assert!(
        !Arc::ptr_eq(&first, e.data.as_ref().expect("data")),
        "no comparator: the new Arc replaces the old one"
    );
    assert_eq!(e.data_seq, 2);
}

/// An observer-only subscription watches without storing a fetcher;
/// revalidation is inert until some call supplies one.
#[test]
fn observer_only_subscription() {
    let mut m = Machine::new();
    let k = key("a");
    m.mutate_set(&k, 7);

    let out = m.handle(Event::Subscribe(Registration {
        key: k.clone(),
        fetcher: None,
        compare: None,
        opts: QueryOptions::default(),
    }));
    let Outcome::Subscribed { .. } = out.outcome else {
        panic!("observer subscription succeeds");
    };
    assert!(
        start_fetch_seqs(&out.effects).is_empty(),
        "nothing to fetch with"
    );
    assert_eq!(m.data_u32(&k), Some(7));

    // Revalidation requests on a fetcher-less entry are inert.
    let out = m.handle(Event::RevalidateRequested { key: k.clone() });
    assert!(out.effects.is_empty());

    // A read that supplies a fetcher makes revalidation live.
    m.read(&k, ReadPolicy::CacheOnly);
    let out = m.handle(Event::RevalidateRequested { key: k.clone() });
    assert_eq!(start_fetch_seqs(&out.effects).len(), 1);
}
