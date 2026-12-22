//! Property tests: random event sequences preserve the seq invariants.
//! Debug assertions inside `handle` run as part of every case.

use proptest::prelude::*;

use super::*;

#[derive(Debug, Clone)]
enum WriteResult {
    Replace(u32),
    KeepCommitted,
    KeepDisplayed,
    Invalidate,
    Failed { rollback: bool },
}

impl From<WriteResult> for MutationResult {
    fn from(result: WriteResult) -> Self {
        match result {
            WriteResult::Replace(value) => Self::Write(CacheWrite::Replace(val(value))),
            WriteResult::KeepCommitted => Self::Write(CacheWrite::KeepCommitted),
            WriteResult::KeepDisplayed => Self::KeepDisplayed,
            WriteResult::Invalidate => Self::Write(CacheWrite::Invalidate),
            WriteResult::Failed { rollback } => Self::Failed {
                error: Some(err("e")),
                rollback,
            },
        }
    }
}

#[derive(Debug, Clone)]
enum Op {
    Read(ReadPolicy),
    Subscribe,
    Unsubscribe(u8),
    Revalidate,
    CommitPending {
        pick: u8,
        ok: bool,
    },
    CommitJunk {
        seq: u64,
        ok: bool,
    },
    MutateSet(u32),
    MutateBegin {
        optimistic: Option<u32>,
    },
    MutateCommit {
        pick: u8,
        result: WriteResult,
        revalidate: bool,
    },
    MutateAbort {
        pick: u8,
        rollback: bool,
    },
    Invalidate,
    Broadcast(SwrEvent),
    TimerGc(u64),
    TimerRefresh(u64),
    Advance(u16),
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        prop::sample::select(vec![
            ReadPolicy::StaleWhileRevalidate,
            ReadPolicy::EnsureFresh,
            ReadPolicy::CacheOnly
        ])
        .prop_map(Op::Read),
        Just(Op::Subscribe),
        any::<u8>().prop_map(Op::Unsubscribe),
        Just(Op::Revalidate),
        (any::<u8>(), any::<bool>()).prop_map(|(pick, ok)| Op::CommitPending { pick, ok }),
        (0u64..6, any::<bool>()).prop_map(|(seq, ok)| Op::CommitJunk { seq, ok }),
        any::<u32>().prop_map(Op::MutateSet),
        proptest::option::of(any::<u32>()).prop_map(|optimistic| Op::MutateBegin { optimistic }),
        (
            any::<u8>(),
            prop_oneof![
                any::<u32>().prop_map(WriteResult::Replace),
                Just(WriteResult::KeepCommitted),
                Just(WriteResult::KeepDisplayed),
                Just(WriteResult::Invalidate),
                any::<bool>().prop_map(|rollback| WriteResult::Failed { rollback }),
            ],
            any::<bool>()
        )
            .prop_map(|(pick, result, revalidate)| Op::MutateCommit {
                pick,
                result,
                revalidate
            }),
        (any::<u8>(), any::<bool>())
            .prop_map(|(pick, rollback)| Op::MutateAbort { pick, rollback }),
        Just(Op::Invalidate),
        prop::sample::select(vec![SwrEvent::Focus, SwrEvent::Online]).prop_map(Op::Broadcast),
        (0u64..6).prop_map(Op::TimerGc),
        (0u64..6).prop_map(Op::TimerRefresh),
        (0u16..5000).prop_map(Op::Advance),
    ]
}

fn check_invariants(inner: &Inner, now: Instant) {
    for (k, e) in &inner.entries {
        assert!(e.data_seq <= e.seq, "data_seq <= seq for {k:?}");
        assert!(e.error_seq <= e.seq, "error_seq <= seq for {k:?}");
        if let Some(s) = e.inflight {
            assert_eq!(s, e.seq, "inflight seq equals entry seq for {k:?}");
            assert_eq!(
                e.mutation_active, 0,
                "no flight during a mutation for {k:?}"
            );
        }
        if e.optimistic.is_some() {
            assert!(e.data_seq < e.seq, "overlay cannot be committed for {k:?}");
            assert!(e.is_stale(Duration::MAX, now));
        }
        assert_eq!(e.data.is_some(), e.data_seq != 0);
        if e.error_seq != 0 {
            assert!(e.error.is_some());
        }
        if e.revalidate_after_mutation {
            assert!(e.mutation_active > 0);
        }
    }
}

fn pick<T>(items: &mut Vec<T>, pick: u8) -> Option<T> {
    if items.is_empty() {
        None
    } else {
        Some(items.remove(usize::from(pick) % items.len()))
    }
}

fn registration(key: &QueryKey) -> Registration {
    Registration {
        key: key.clone(),
        fetcher: Some(test_fetcher()),
        compare: None,
        opts: QueryOptions::default(),
    }
}

fn response(ok: bool) -> Result<ErasedValue, ErasedValue> {
    if ok { Ok(val(0)) } else { Err(err("e")) }
}

proptest! {
    #[test]
    fn random_event_sequences_preserve_invariants(
        ops in proptest::collection::vec(op_strategy(), 1..100)
    ) {
        let Machine { mut inner, mut now } = Machine::new();
        let k = key("k");
        let mut pending_fetches: Vec<Flight> = Vec::new();
        let mut subs: Vec<u64> = Vec::new();
        let mut tokens: Vec<MutationToken> = Vec::new();
        for op in ops {
            let ev = match op {
                Op::Read(policy) => Event::Read { query: registration(&k), policy },
                Op::Subscribe => Event::Subscribe(registration(&k)),
                Op::Unsubscribe(p) => match pick(&mut subs, p) {
                    Some(sub_id) => Event::Unsubscribe { key: k.clone(), sub_id },
                    None => continue,
                },
                Op::Revalidate => Event::RevalidateRequested { key: k.clone() },
                Op::CommitPending { pick: p, ok } => {
                    let Some(flight) = pick(&mut pending_fetches, p) else { continue };
                    Event::Commit { flight, result: response(ok) }
                }
                Op::CommitJunk { seq, ok } => {
                    // Generate stale identities, not forged current ones.
                    if pending_fetches.iter().any(|flight| flight.seq == seq) {
                        continue;
                    }
                    let flight = Flight { key: k.clone(), incarnation: seq % 3, seq };
                    Event::Commit { flight, result: response(ok) }
                }
                Op::MutateSet(v) => Event::MutateSet { key: k.clone(), value: val(v) },
                Op::MutateBegin { optimistic } => Event::MutateBegin {
                    key: k.clone(),
                    optimistic: optimistic.map(val),
                },
                Op::MutateCommit { pick: p, result, revalidate } => {
                    let Some(token) = pick(&mut tokens, p) else { continue };
                    Event::MutateEnd { token, result: result.into(), revalidate }
                }
                Op::MutateAbort { pick: p, rollback } => match pick(&mut tokens, p) {
                    Some(token) => Event::MutateEnd {
                        token,
                        result: MutationResult::Failed { error: None, rollback },
                        revalidate: true,
                    },
                    None => continue,
                },
                Op::Invalidate => Event::Invalidate(Invalidation::Prefix(vec![Segment::Str("k".into())])),
                Op::Broadcast(ev) => Event::Broadcast { ev },
                Op::TimerGc(generation) => Event::TimerFired {
                    key: k.clone(),
                    kind: TimerKind::Gc,
                    generation,
                },
                Op::TimerRefresh(generation) => Event::TimerFired {
                    key: k.clone(),
                    kind: TimerKind::Refresh,
                    generation,
                },
                Op::Advance(ms) => {
                    now += Duration::from_millis(u64::from(ms));
                    continue;
                }
            };
            let out = inner.handle(ev, now);
            match out.outcome {
                Outcome::Subscribed { sub_id, .. } => subs.push(sub_id),
                Outcome::Mutation(token) => tokens.push(token),
                _ => {}
            }
            for effect in out.effects {
                if let Effect::StartFetch { flight, .. } = effect {
                    pending_fetches.push(flight);
                }
            }
            check_invariants(&inner, now);
        }
    }
}
