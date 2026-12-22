//! Mix reads, writes and delayed callbacks. Drive the machine with the same
//! single-use tokens that the asynchronous shell receives from its effects.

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
    Subscribe {
        poll: Option<u16>,
        gc: u16,
    },
    DropWaiter(u8),
    Unsubscribe(u8),
    Revalidate,
    Interrupt(u8),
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
    FireTimer(u8),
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
        (prop::option::of(0u16..5000), 0u16..5000)
            .prop_map(|(poll, gc)| Op::Subscribe { poll, gc }),
        any::<u8>().prop_map(Op::DropWaiter),
        any::<u8>().prop_map(Op::Unsubscribe),
        Just(Op::Revalidate),
        any::<u8>().prop_map(Op::Interrupt),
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
        any::<u8>().prop_map(Op::FireTimer),
        (0u16..5000).prop_map(Op::Advance),
    ]
}

fn pick<T>(items: &mut Vec<T>, index: u8) -> Option<T> {
    (!items.is_empty()).then(|| items.swap_remove(usize::from(index) % items.len()))
}

fn response(ok: bool) -> Result<ErasedValue, ErasedValue> {
    if ok { Ok(val(0)) } else { Err(err("e")) }
}

/// Incarnation zero is never issued, even when the sequence aliases a flight.
fn foreign_flight(k: &QueryKey, seq: u64) -> Flight {
    Flight {
        entry: EntryId {
            key: k.clone(),
            incarnation: Incarnation::default(),
        },
        seq: Sequence(seq),
    }
}

#[derive(Default)]
struct Pending {
    flights: Vec<Flight>,
    timers: Vec<(Instant, TimerToken)>,
    subs: Vec<SubscriptionId>,
    waiters: Vec<WaiterToken>,
    writes: Vec<MutationToken>,
}

impl Pending {
    fn step(&mut self, m: &mut Machine, k: &QueryKey, op: Op) -> Option<Vec<Effect>> {
        let effects = match op {
            Op::Read(policy) => {
                let out = m.read(k, policy);
                if let ReadOutcome::Wait {
                    waiter: Some(token),
                    ..
                } = out.outcome
                {
                    self.waiters.push(token);
                }
                out.effects
            }
            Op::DropWaiter(p) => {
                m.handle(Event::WaiterDropped(pick(&mut self.waiters, p)?))
                    .effects
            }
            Op::Subscribe { poll, gc } => {
                let out = m.subscribe(
                    k,
                    QueryOptions {
                        refresh_interval: poll.map(|ms| Duration::from_millis(u64::from(ms))),
                        gc_time: Duration::from_millis(u64::from(gc)),
                        ..QueryOptions::default()
                    },
                );
                self.subs.push(out.outcome.sub_id);
                out.effects
            }
            Op::Unsubscribe(p) => m.unsubscribe(k, pick(&mut self.subs, p)?).effects,
            Op::Revalidate => m.handle(Revalidate(k.clone())).effects,
            Op::Interrupt(p) => m.handle(Interrupted(pick(&mut self.flights, p)?)).effects,
            Op::CommitPending { pick: p, ok } => {
                let flight = pick(&mut self.flights, p)?;
                m.finish(flight, response(ok)).effects
            }
            Op::CommitJunk { seq, ok } => {
                assert!(
                    m.finish(foreign_flight(k, seq), response(ok))
                        .effects
                        .is_empty()
                );
                Vec::new()
            }
            Op::MutateSet(v) => m.mutate_set(k, v).effects,
            Op::MutateBegin { optimistic } => {
                let out = m.handle(BeginMutation {
                    key: k.clone(),
                    optimistic: optimistic.map(val),
                });
                self.writes.push(out.outcome);
                out.effects
            }
            Op::MutateCommit {
                pick: p,
                result,
                revalidate,
            } => {
                m.handle(Event::MutateEnd {
                    token: pick(&mut self.writes, p)?,
                    result: result.into(),
                    revalidate,
                })
                .effects
            }
            Op::MutateAbort { pick: p, rollback } => {
                m.handle(Event::MutateEnd {
                    token: pick(&mut self.writes, p)?,
                    result: MutationResult::Failed {
                        error: None,
                        rollback,
                    },
                    revalidate: true,
                })
                .effects
            }
            Op::Invalidate => {
                m.handle(Event::Invalidate(Invalidation::Exact(k.clone())))
                    .effects
            }
            Op::Broadcast(ev) => m.handle(Event::Broadcast { ev }).effects,
            Op::FireTimer(p) => {
                let (mut at, mut token) = pick(&mut self.timers, p)?;
                if let Some((earlier, _)) = m.inner.resume_gc(&mut token) {
                    assert!(earlier < at);
                    at = earlier;
                }
                m.now = m.now.max(at);
                m.handle(Event::TimerFired(token)).effects
            }
            Op::Advance(ms) => {
                m.advance(Duration::from_millis(u64::from(ms)));
                Vec::new()
            }
        };
        Some(effects)
    }

    fn check(&self, m: &Machine, k: &QueryKey) {
        let stats = m.inner.stats();
        let entries = &m.inner.entries;
        assert_eq!(stats.entries, entries.len());
        assert_eq!(
            stats.idle_entries,
            entries.values().filter(|e| e.is_quiescent()).count()
        );
        assert_eq!(
            stats.inflight,
            entries.values().filter(|e| e.inflight().is_some()).count()
        );
        assert_eq!(stats.subscribers, self.subs.len());
        m.inner.idle.check(entries);
        let Some(e) = entries.get(k) else {
            assert!(self.subs.is_empty() && self.waiters.is_empty() && self.writes.is_empty());
            return;
        };
        let snapshot = e.snapshot_now();
        assert_eq!(e.opts.subs.len(), self.subs.len());
        let mut expected = BTreeMap::new();
        for d in e
            .opts
            .subs
            .values()
            .filter_map(|o| o.refresh_interval)
            .filter(|d| !d.is_zero())
        {
            *expected.entry(d).or_default() += 1;
        }
        assert_eq!(e.opts.intervals, expected);
        assert_eq!(e.waiters, self.waiters.len());
        let active = match &e.activity {
            Activity::Mutating(batch) => batch.active.get(),
            _ => 0,
        };
        assert_eq!(active, self.writes.len());
        assert_eq!(snapshot.is_mutating, !self.writes.is_empty());
        assert!(snapshot.data_seq <= e.seq.get());
        assert!(snapshot.error_seq <= e.seq.get());
        assert!(snapshot.interrupted_seq <= e.seq.get());
        if let Some(seq) = snapshot.inflight {
            assert!(!snapshot.is_mutating);
            assert_eq!(seq, e.seq.get());
            assert_eq!(
                self.flights
                    .iter()
                    .filter(|f| f.entry.incarnation == e.incarnation && f.seq.get() == seq)
                    .count(),
                1
            );
        }
        if snapshot.is_optimistic {
            assert!(snapshot.data_seq < e.seq.get());
            assert!(e.is_stale(Duration::MAX, m.now));
        }
        assert_eq!(e.content.data().is_some(), snapshot.data_seq != 0);
        assert_eq!(snapshot.updated_at.is_some(), snapshot.data_seq != 0);
        if snapshot.error_seq != 0 {
            assert!(snapshot.error.is_some());
        }
    }
}

proptest! {
    #[test]
    fn random_event_sequences_preserve_invariants(
        ops in proptest::collection::vec(op_strategy(), 1..100),
        cancel in any::<bool>(),
        limit in proptest::option::of(0..=2_usize),
    ) {
        let mut m = Machine::new();
        m.inner.idle = IdleQueue::new(limit);
        if cancel {
            m.inner.cancellation_policy = CancellationPolicy::CancelWhenUnused;
        }
        let k = key("k");
        let mut pending = Pending::default();
        for op in ops {
            let Some(effects) = pending.step(&mut m, &k, op) else { continue };
            assert!(notify_count(&effects) <= 1);
            for effect in effects {
                match effect {
                    Effect::StartFetch { flight, cancel: signal, .. } => {
                        assert_eq!(signal.is_some(), cancel);
                        pending.flights.push(flight);
                    }
                    Effect::ScheduleTimer { token, at, .. } => pending.timers.push((at, token)),
                    Effect::Notify { .. } | Effect::ReleaseSignal(_) => {}
                }
            }
            pending.check(&m, &k);
        }
    }
}
