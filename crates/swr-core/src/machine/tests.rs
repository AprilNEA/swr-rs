//! Synchronous state-machine harness and effect assertions.

use super::*;
use crate::erased::{ErasedValue, erased_eq};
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

fn start_fetch_seqs(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::StartFetch { flight, .. } => Some(flight.seq.get()),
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

fn gc_timers(effects: Vec<Effect>) -> Vec<(Instant, TimerToken)> {
    effects
        .into_iter()
        .filter_map(|e| match e {
            Effect::ScheduleTimer { token, at, .. } if matches!(token.kind, TimerKind::Gc(_)) => {
                Some((at, token))
            }
            _ => None,
        })
        .collect()
}

fn refresh_timers(effects: Vec<Effect>) -> Vec<(Instant, TimerToken)> {
    effects
        .into_iter()
        .filter_map(|e| match e {
            Effect::ScheduleTimer { token, at, .. }
                if matches!(token.kind, TimerKind::Refresh(_)) =>
            {
                Some((at, token))
            }
            _ => None,
        })
        .collect()
}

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

    fn handle<C: Command>(&mut self, command: C) -> HandleOutput<C::Output> {
        self.inner.handle(command, self.now)
    }

    fn entry(&self, key: &QueryKey) -> &EntryCore {
        self.inner.entries.get(key).expect("entry exists")
    }

    fn snapshot(&self, key: &QueryKey) -> Snapshot {
        self.entry(key).snapshot_now()
    }

    fn data_u32(&self, key: &QueryKey) -> Option<u32> {
        self.entry(key).content.displayed().map(as_u32)
    }

    fn read(&mut self, key: &QueryKey, policy: ReadPolicy) -> HandleOutput<ReadOutcome> {
        self.handle(Read {
            policy,
            query: registration(key, QueryOptions::default()),
        })
    }

    fn subscribe(&mut self, key: &QueryKey, opts: QueryOptions) -> HandleOutput<Subscription> {
        self.handle(Subscribe(registration(key, opts)))
    }

    fn unsubscribe(&mut self, key: &QueryKey, sub_id: SubscriptionId) -> HandleOutput {
        self.handle(Event::Unsubscribe {
            key: key.clone(),
            sub_id,
        })
    }

    fn commit(
        &mut self,
        key: &QueryKey,
        seq: u64,
        result: Result<ErasedValue, ErasedValue>,
    ) -> HandleOutput {
        let entry = self.entry(key).id(key);
        self.finish(
            Flight {
                entry,
                seq: Sequence(seq),
            },
            result,
        )
    }
    fn finish(&mut self, flight: Flight, result: Result<ErasedValue, ErasedValue>) -> HandleOutput {
        let comparison = self.inner.comparison(&flight);
        let equal = comparison
            .as_ref()
            .filter(|c| result.as_ref().is_ok_and(|value| c.equal(value)));
        self.handle(Commit {
            flight: &flight,
            result,
            equal,
        })
    }

    fn commit_ok(&mut self, key: &QueryKey, seq: u64, v: u32) -> HandleOutput {
        self.commit(key, seq, Ok(val(v)))
    }

    fn commit_err(&mut self, key: &QueryKey, seq: u64, msg: &str) -> HandleOutput {
        self.commit(key, seq, Err(err(msg)))
    }

    fn mutate_set(&mut self, key: &QueryKey, v: u32) -> HandleOutput {
        self.handle(Event::MutateSet {
            key: key.clone(),
            value: val(v),
        })
    }

    fn mutate_begin(&mut self, key: &QueryKey, optimistic: Option<u32>) -> MutationToken {
        self.handle(BeginMutation {
            key: key.clone(),
            optimistic: optimistic.map(val),
        })
        .outcome
    }
}

fn registration(key: &QueryKey, opts: QueryOptions) -> Registration {
    Registration {
        key: key.clone(),
        fetcher: Some(test_fetcher()),
        compare: None,
        opts,
    }
}

fn wait_target(out: &HandleOutput<ReadOutcome>) -> u64 {
    let ReadOutcome::Wait { target, .. } = &out.outcome else {
        panic!("expected a waiting read")
    };
    target.get()
}

fn ready_snapshot(out: &HandleOutput<ReadOutcome>) -> &Snapshot {
    let ReadOutcome::Ready(snapshot) = &out.outcome else {
        panic!("expected an immediate read")
    };
    snapshot
}
