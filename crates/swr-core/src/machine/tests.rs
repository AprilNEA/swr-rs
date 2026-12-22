//! Synchronous state-machine harness and effect assertions.

use super::*;
use crate::erased::erased_eq;
use crate::{CacheWrite, ReadPolicy, Segment, SwrEvent};

mod cancellation;
mod lifecycle;
mod properties;
mod reads;
mod writes;

fn test_fetcher() -> ErasedFetcher {
    Arc::new(|| Box::pin(async { Ok(val(0)) }))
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
            Effect::StartFetch { flight, .. } => Some(flight.seq),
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
    #[expect(clippy::disallowed_methods, reason = "seed the manual test clock once")]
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
            policy,
            query: Registration {
                key: key.clone(),
                fetcher: Some(test_fetcher()),
                compare: None,
                opts: QueryOptions::default(),
            },
        })
    }

    fn subscribe(&mut self, key: &QueryKey, opts: QueryOptions) -> (u64, HandleOutput) {
        let out = self.handle(Event::Subscribe(Registration {
            key: key.clone(),
            fetcher: Some(test_fetcher()),
            compare: None,
            opts,
        }));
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
        self.handle(Event::Commit {
            flight: Flight {
                key: key.clone(),
                incarnation,
                seq,
            },
            result: Ok(val(v)),
        })
    }

    fn commit_err(&mut self, key: &QueryKey, seq: u64, msg: &str) -> HandleOutput {
        let incarnation = self.incarnation(key);
        self.handle(Event::Commit {
            flight: Flight {
                key: key.clone(),
                incarnation,
                seq,
            },
            result: Err(err(msg)),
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
