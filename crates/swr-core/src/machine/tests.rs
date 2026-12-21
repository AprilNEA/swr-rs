//! State-machine unit tests. Pure synchronous: events
//! in, state and effects asserted, no async runtime.
#![allow(
    clippy::disallowed_methods,
    reason = "tests construct base instants directly; the Runtime::now rule applies to library code"
)]

use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::erased::{BoxedFuture, erased_eq};
use crate::{CacheWrite, Segment};

fn test_fetcher() -> ErasedFetcher {
    Arc::new(|_key: QueryKey| {
        Box::pin(async { Ok(Arc::new(0u32) as ErasedValue) })
            as BoxedFuture<Result<ErasedValue, ErasedValue>>
    })
}

fn val(n: u32) -> ErasedValue {
    Arc::new(n)
}

fn err(msg: &str) -> ErasedValue {
    Arc::new(msg.to_string())
}

fn as_u32(v: &ErasedValue) -> u32 {
    *v.downcast_ref::<u32>().expect("test value is u32")
}

fn key(name: &str) -> QueryKey {
    QueryKey::new::<u32, String>(name)
}

/// Effects helpers.
fn start_fetch_seqs(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::StartFetch { seq, .. } => Some(*seq),
            _ => None,
        })
        .collect()
}

fn notify_count(effects: &[Effect]) -> usize {
    effects
        .iter()
        .filter(|e| matches!(e, Effect::Notify { .. }))
        .count()
}

fn timers(effects: &[Effect], want: TimerKind) -> Vec<(Instant, u64)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::ScheduleTimer {
                kind,
                at,
                generation,
                ..
            } if *kind == want => Some((*at, *generation)),
            _ => None,
        })
        .collect()
}

/// Test harness around `Inner` with a manual clock.
struct Machine {
    inner: Inner,
    now: Instant,
}

impl Machine {
    fn new() -> Self {
        Self {
            inner: Inner::new(QueryOptions::default()),
            now: Instant::now(),
        }
    }

    fn advance(&mut self, d: Duration) {
        self.now += d;
    }

    fn handle(&mut self, ev: Event) -> HandleOutput {
        self.inner.handle(ev, self.now)
    }

    fn entry(&self, key: &QueryKey) -> &EntryCore {
        self.inner.entries.get(key).expect("entry exists")
    }

    fn data_u32(&self, key: &QueryKey) -> Option<u32> {
        self.entry(key).displayed().map(as_u32)
    }

    fn read(&mut self, key: &QueryKey, policy: ReadPolicy) -> HandleOutput {
        self.handle(Event::Read {
            key: key.clone(),
            policy,
            fetcher: Some(test_fetcher()),
            compare: None,
            opts: QueryOptions::default(),
        })
    }

    fn subscribe(&mut self, key: &QueryKey, opts: QueryOptions) -> (u64, HandleOutput) {
        let out = self.handle(Event::Subscribe {
            key: key.clone(),
            fetcher: Some(test_fetcher()),
            compare: None,
            opts,
        });
        let Outcome::Subscribed { sub_id, .. } = out.outcome else {
            panic!("Subscribe yields Subscribed");
        };
        (
            sub_id,
            HandleOutput {
                outcome: Outcome::None,
                effects: out.effects,
            },
        )
    }

    fn unsubscribe(&mut self, key: &QueryKey, sub_id: u64) -> HandleOutput {
        self.handle(Event::Unsubscribe {
            key: key.clone(),
            sub_id,
        })
    }

    /// The current incarnation of `key`'s entry (0 for a missing entry, so
    /// commits to removed entries exercise the missing-entry guard, not the
    /// incarnation fence).
    fn incarnation(&self, key: &QueryKey) -> u64 {
        self.inner.entries.get(key).map_or(0, |e| e.incarnation)
    }

    fn commit_ok(&mut self, key: &QueryKey, seq: u64, v: u32) -> HandleOutput {
        let incarnation = self.incarnation(key);
        self.handle(Event::CommitOk {
            key: key.clone(),
            incarnation,
            seq,
            value: val(v),
        })
    }

    fn commit_err(&mut self, key: &QueryKey, seq: u64, msg: &str) -> HandleOutput {
        let incarnation = self.incarnation(key);
        self.handle(Event::CommitErr {
            key: key.clone(),
            incarnation,
            seq,
            error: err(msg),
        })
    }

    fn mutate_set(&mut self, key: &QueryKey, v: u32) -> HandleOutput {
        self.handle(Event::MutateSet {
            key: key.clone(),
            value: val(v),
        })
    }

    fn mutate_begin(
        &mut self,
        key: &QueryKey,
        optimistic: Option<u32>,
    ) -> (MutationToken, HandleOutput) {
        let out = self.handle(Event::MutateBegin {
            key: key.clone(),
            optimistic: optimistic.map(val),
        });
        let Outcome::Mutation(token) = out.outcome else {
            panic!("MutateBegin yields Mutation");
        };
        (
            token,
            HandleOutput {
                outcome: Outcome::None,
                effects: out.effects,
            },
        )
    }
}

fn wait_target(out: &HandleOutput) -> u64 {
    match &out.outcome {
        Outcome::Read(ReadOutcome::Wait { target, .. }) => *target,
        other => panic!("expected Wait outcome, got {:?}", outcome_kind(other)),
    }
}

fn ready_snapshot(out: &HandleOutput) -> &Snapshot {
    match &out.outcome {
        Outcome::Read(ReadOutcome::Ready(snap)) => snap,
        other => panic!("expected Ready outcome, got {:?}", outcome_kind(other)),
    }
}

fn outcome_kind(outcome: &Outcome) -> &'static str {
    match outcome {
        Outcome::None => "None",
        Outcome::Read(ReadOutcome::Ready(_)) => "Read(Ready)",
        Outcome::Read(ReadOutcome::Wait { .. }) => "Read(Wait)",
        Outcome::Read(ReadOutcome::NoFetcher) => "Read(NoFetcher)",
        Outcome::Subscribed { .. } => "Subscribed",
        Outcome::Mutation(_) => "Mutation",
    }
}

/// a local write interrupts the flight; the late commit is dropped
///.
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

/// invalidate discards the flight and refetches; the old response is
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

/// a local write between the optimistic write and the failed commit wins;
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

/// failed mutation rolls the optimistic write back to the snapshot
/// (data, error, data_seq, updated_at).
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

/// an active mutation vetoes fetch commits; populate writes the result and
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

/// CommitErr keeps old data and updated_at; the error slots in beside the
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
    assert!(start_fetch_seqs(&out.effects).is_empty());

    let e = m.entry(&k);
    assert_eq!(m.data_u32(&k), Some(10), "data untouched");
    assert_eq!(e.updated_at, t0, "updated_at untouched");
    assert!(e.error.is_some());
    assert_eq!(e.error_seq, 2);
    assert!(e.inflight.is_none());
}

/// concurrent reads deduplicate onto one flight and share the target seq.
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

/// a new subscription bumps gc_gen, so the pending GC timer is ignored
/// when it fires.
#[test]
fn gc_generation() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.mutate_set(&k, 1);
    assert_eq!(
        timers(&out.effects, TimerKind::Gc).len(),
        1,
        "idle entry schedules GC"
    );

    let (sub, _) = m.subscribe(&k, QueryOptions::default());
    let out = m.unsubscribe(&k, sub);
    let gc = timers(&out.effects, TimerKind::Gc);
    assert_eq!(gc.len(), 1);
    let (at, generation) = gc[0];
    assert_eq!(at, m.now + Duration::from_secs(300), "default gc_time");

    m.subscribe(&k, QueryOptions::default());
    let out = m.handle(Event::TimerFired {
        key: k.clone(),
        kind: TimerKind::Gc,
        generation,
    });
    assert!(out.effects.is_empty());
    assert!(
        m.inner.entries.contains_key(&k),
        "stale timer ignored; entry alive"
    );
}

/// an in-flight request defers GC scheduling until its commit lands.
#[test]
fn gc_deferred_by_inflight() {
    let mut m = Machine::new();
    let k = key("a");
    let (sub, out) = m.subscribe(&k, QueryOptions::default());
    assert_eq!(start_fetch_seqs(&out.effects), [1]);

    let out = m.unsubscribe(&k, sub);
    assert!(
        timers(&out.effects, TimerKind::Gc).is_empty(),
        "inflight defers GC"
    );

    let out = m.commit_ok(&k, 1, 10);
    assert_eq!(
        timers(&out.effects, TimerKind::Gc).len(),
        1,
        "GC scheduled after commit"
    );
}

/// refresh interval aggregates to the min; the generation fences stale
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

    let (sub_a, out) = m.subscribe(&k, five);
    let rf = timers(&out.effects, TimerKind::Refresh);
    assert_eq!(rf.len(), 1);
    assert_eq!(rf[0].0, m.now + Duration::from_secs(5));

    let (sub_b, out) = m.subscribe(&k, ten);
    let rf = timers(&out.effects, TimerKind::Refresh);
    assert_eq!(rf.len(), 1);
    assert_eq!(rf[0].0, m.now + Duration::from_secs(5), "min interval wins");

    let out = m.unsubscribe(&k, sub_a);
    let rf = timers(&out.effects, TimerKind::Refresh);
    assert_eq!(rf.len(), 1);
    assert_eq!(
        rf[0].0,
        m.now + Duration::from_secs(10),
        "remaining subscriber's interval"
    );
    let live_gen = rf[0].1;

    let out = m.unsubscribe(&k, sub_b);
    assert!(
        timers(&out.effects, TimerKind::Refresh).is_empty(),
        "no subscribers, no reschedule"
    );

    let out = m.handle(Event::TimerFired {
        key: k.clone(),
        kind: TimerKind::Refresh,
        generation: live_gen,
    });
    assert!(
        out.effects.is_empty(),
        "stale refresh timer fenced by generation"
    );
}

/// prefix invalidation crosses value types; active entries refetch,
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

/// broadcasts only disturb active, stale, idle entries.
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
    assert!(m.entry(&ka).inflight.is_none(), "fresh entry untouched");
    assert!(
        m.entry(&kb).inflight.is_none(),
        "unsubscribed entry untouched"
    );
    assert!(m.entry(&kc).inflight.is_none(), "mutating entry untouched");
    assert!(
        m.entry(&kd).inflight.is_some(),
        "stale active entry refetches"
    );
}

/// StartFetch precedes Notify and same-key notifies merge.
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

/// a stale SWR read returns the old value immediately plus exactly one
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
    assert!(start_fetch_seqs(&out.effects).is_empty());
    assert_eq!(
        as_u32(ready_snapshot(&out).data.as_ref().expect("data")),
        10
    );
}

/// focus revalidation is throttled per entry; online events and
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
    let (_, out) = m.subscribe(&k, QueryOptions::immutable());
    assert_eq!(
        start_fetch_seqs(&out.effects),
        [1],
        "first load still happens"
    );
    m.commit_ok(&k, 1, 1);

    m.advance(Duration::from_secs(60 * 60 * 24 * 365));
    let out = m.handle(Event::Read {
        key: k.clone(),
        policy: ReadPolicy::StaleWhileRevalidate,
        fetcher: Some(test_fetcher()),
        compare: None,
        opts: QueryOptions::immutable(),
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

    let out = m.handle(Event::RevalidateRequested { key: k.clone() });
    assert_eq!(
        start_fetch_seqs(&out.effects).len(),
        1,
        "manual revalidate works"
    );
}

/// An equal commit keeps the stored `Arc` while seq,
/// updated_at, and the notify all advance; an unequal commit replaces it.
#[test]
fn structural_sharing_keeps_the_arc_on_equal_commits() {
    let mut m = Machine::new();
    let k = key("a");
    let out = m.handle(Event::Subscribe {
        key: k.clone(),
        fetcher: Some(test_fetcher()),
        compare: Some(erased_eq::<u32>()),
        opts: QueryOptions {
            stale_time: Duration::ZERO,
            ..QueryOptions::default()
        },
    });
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

/// after GC removal and rebuild, a commit from the previous
/// incarnation is fenced even when its seq aliases the new flight's seq.
#[test]
fn cross_incarnation_commit_is_fenced() {
    let mut m = Machine::new();
    let k = key("a");

    // Incarnation A: start flight seq 1, then a local write discards it —
    // the fetch task keeps running detached.
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1]);
    let old_incarnation = m.incarnation(&k);
    let out = m.mutate_set(&k, 7);
    // Entry is quiescent now; GC fires and removes it.
    let (_, generation) = timers(&out.effects, TimerKind::Gc)[0];
    m.advance(Duration::from_secs(301));
    m.handle(Event::TimerFired {
        key: k.clone(),
        kind: TimerKind::Gc,
        generation,
    });
    assert!(!m.inner.entries.contains_key(&k), "entry collected");

    // Incarnation B: rebuilt entry restarts its seq space at 1.
    let out = m.read(&k, ReadPolicy::StaleWhileRevalidate);
    assert_eq!(start_fetch_seqs(&out.effects), [1], "seq space restarted");
    let new_incarnation = m.incarnation(&k);
    assert_ne!(old_incarnation, new_incarnation);

    // The old incarnation's flight commits with the aliasing seq: fenced.
    let out = m.handle(Event::CommitOk {
        key: k.clone(),
        incarnation: old_incarnation,
        seq: 1,
        value: val(111),
    });
    assert!(out.effects.is_empty(), "cross-incarnation commit dropped");
    assert_eq!(m.data_u32(&k), None, "stale value must not land");

    // The new incarnation's own commit applies normally.
    m.commit_ok(&k, 1, 222);
    assert_eq!(m.data_u32(&k), Some(222));
}

/// an observer-only subscription watches without storing a fetcher;
/// revalidation is inert until some call supplies one.
#[test]
fn observer_only_subscription() {
    let mut m = Machine::new();
    let k = key("a");
    m.mutate_set(&k, 7);

    let out = m.handle(Event::Subscribe {
        key: k.clone(),
        fetcher: None,
        compare: None,
        opts: QueryOptions::default(),
    });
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
    let wakes = Arc::new(Wakes(AtomicU32::new(0)));
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(Pin::new(&mut cancel).poll(&mut cx).is_pending());
    let out = m.unsubscribe(&k, sub);
    assert!(m.entry(&k).inflight.is_none());
    assert!(m.entry(&k).invalidated_at.is_some());
    assert_eq!(
        wakes.0.load(Ordering::SeqCst),
        0,
        "handle did not wake under lock"
    );
    drop(out);
    assert_eq!(
        wakes.0.load(Ordering::SeqCst),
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
