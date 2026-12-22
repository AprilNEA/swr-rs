//! Reference ledger for the public protocol, not the cache's implementation.
//! Time is paused: only subscriptions, commands and explicitly released gates act.

use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;
use swr_core::{
    CacheWrite, CancellationPolicy, QueryHandle, QueryOptions, QueryState, ReadPolicy,
    RevalidateOutcome, SwrClient,
};
use tokio::sync::oneshot;

use super::super::Typed;
use super::{Loader, pending, settle};
use crate::common::TestRuntime;

#[derive(Clone, Copy, Debug)]
enum Decision {
    Keep,
    Replace(u32),
    Invalidate,
    Fail,
    Drop,
}

#[derive(Clone, Debug)]
enum Step {
    Subscribe(bool),
    Unsubscribe,
    Load(u8, u32),
    Refresh,
    Invalidate,
    Set(u32),
    Begin(Option<u32>),
    Finish(u8, Decision),
    SwrHit,
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let decision = prop_oneof![
        Just(Decision::Keep),
        (1..10_u32).prop_map(Decision::Replace),
        Just(Decision::Invalidate),
        Just(Decision::Fail),
        Just(Decision::Drop),
    ];
    prop::collection::vec(
        prop_oneof![
            2 => any::<bool>().prop_map(Step::Subscribe),
            2 => Just(Step::Unsubscribe),
            3 => (any::<u8>(), 1..10_u32).prop_map(|(i, v)| Step::Load(i, v)),
            2 => Just(Step::Refresh),
            2 => Just(Step::Invalidate),
            2 => (1..10_u32).prop_map(Step::Set),
            4 => prop::option::of(1..10_u32).prop_map(Step::Begin),
            4 => (any::<u8>(), decision).prop_map(|(i, d)| Step::Finish(i, d)),
            2 => Just(Step::SwrHit),
        ],
        1..65,
    )
}

#[derive(Default)]
struct Flight {
    background: bool,
    ended: bool,
}

struct Write {
    ticket: usize,
    invalidation: usize,
    active: bool,
}

/// The ledger records ownership and outstanding obligations. A losing command
/// may release its gate, but cannot recover ownership, even if the winner ends.
#[derive(Default)]
struct Model {
    committed: Option<u32>,
    overlay: Option<u32>,
    stale: bool,
    invalidation: usize,
    owner: usize,
    writes: Vec<Write>,
    flights: Vec<Flight>,
    current: Option<usize>,
    subscribers: usize,
    read_demand: bool,
    manual_demand: bool,
    manual_background: bool,
    background_demand: bool,
}

impl Model {
    fn writing(&self) -> bool {
        self.writes.iter().any(|w| w.active)
    }

    fn start(&mut self, background: bool) {
        self.current = Some(self.flights.len());
        self.flights.push(Flight {
            background,
            ended: false,
        });
    }

    fn interrupt(&mut self, policy: CancellationPolicy) {
        if let Some(i) = self.current.take() {
            // Detached reads can outlive their original subscribers. Check for
            // remaining interest at release, not at the instant of interruption.
            self.read_demand = true;
            self.background_demand |= self.flights[i].background;
            if policy == CancellationPolicy::CancelWhenUnused {
                self.flights[i].ended = true;
            }
        }
    }

    fn release(&mut self) {
        if !self.writing() && self.current.is_none() {
            if self.manual_demand
                || self.background_demand
                || (self.read_demand && self.subscribers > 0)
            {
                self.start(
                    self.manual_background || self.background_demand || self.subscribers == 0,
                );
            }
            self.manual_demand = false;
            self.manual_background = false;
            self.background_demand = false;
            self.read_demand = false;
        }
    }

    fn select_write(&self, i: u8) -> Option<usize> {
        (!self.writes.is_empty())
            .then(|| usize::from(i) % self.writes.len())
            .filter(|&i| self.writes[i].active)
    }

    fn select_load(&self, i: u8) -> Option<usize> {
        (!self.flights.is_empty())
            .then(|| usize::from(i) % self.flights.len())
            .filter(|&i| !self.flights[i].ended)
    }

    fn apply(&mut self, step: &Step, policy: CancellationPolicy) {
        match *step {
            Step::Subscribe(expired) => {
                self.subscribers += 1;
                if self.committed.is_none() || self.stale || expired {
                    if self.writing() {
                        self.read_demand = true;
                    } else if self.current.is_none() {
                        self.start(false);
                    }
                }
            }
            Step::Unsubscribe => {
                self.subscribers = self.subscribers.saturating_sub(1);
                if self.subscribers == 0 && policy == CancellationPolicy::CancelWhenUnused {
                    if let Some(i) = self.current {
                        if !self.flights[i].background {
                            self.flights[i].ended = true;
                            self.current = None;
                            self.stale = true;
                        }
                    }
                }
            }
            Step::Load(i, value) => {
                if let Some(i) = self.select_load(i) {
                    self.flights[i].ended = true;
                    if self.current == Some(i) {
                        self.current = None;
                        self.committed = Some(value);
                        self.stale = false;
                    }
                }
            }
            Step::Refresh => {
                if self.writing() {
                    self.manual_demand = true;
                    self.manual_background |= self.subscribers == 0;
                } else if let Some(i) = self.current {
                    self.flights[i].background |= self.subscribers == 0;
                } else {
                    self.start(self.subscribers == 0);
                }
            }
            Step::Invalidate => {
                self.interrupt(policy);
                self.invalidation += 1;
                self.stale = true;
                if self.writing() {
                    self.read_demand = true;
                } else {
                    self.read_demand = false;
                    self.background_demand = false;
                    if self.subscribers > 0 {
                        self.start(false);
                    }
                }
            }
            Step::Set(value) => {
                self.interrupt(policy);
                self.owner += 1;
                self.committed = Some(value);
                self.overlay = None;
                self.stale = false;
                self.read_demand = false;
                self.background_demand = false;
            }
            Step::Begin(optimistic) => {
                self.interrupt(policy);
                self.owner += 1;
                self.overlay = optimistic;
                self.writes.push(Write {
                    ticket: self.owner,
                    invalidation: self.invalidation,
                    active: true,
                });
            }
            Step::Finish(i, decision) => {
                if let Some(i) = self.select_write(i) {
                    self.writes[i].active = false;
                    if self.writes[i].ticket == self.owner {
                        self.overlay = None;
                        match decision {
                            Decision::Replace(value) => {
                                self.committed = Some(value);
                                self.stale = self.invalidation > self.writes[i].invalidation;
                                self.read_demand = self.stale;
                                self.background_demand &= self.stale;
                            }
                            Decision::Invalidate => {
                                self.stale = true;
                                self.read_demand = true;
                            }
                            Decision::Keep | Decision::Fail | Decision::Drop => {}
                        }
                    }
                    self.release();
                }
            }
            Step::SwrHit => {
                // A stale or absent base creates demand. An optimistic
                // display on top of fresh data alone does not.
                if self.stale || self.committed.is_none() {
                    if self.writing() {
                        self.background_demand = true;
                    } else if let Some(i) = self.current {
                        self.flights[i].background = true;
                    } else {
                        self.start(true);
                    }
                }
            }
        }
    }

    fn check(&self, state: QueryState<u32, String>) {
        assert_eq!(
            state.data.as_deref().copied(),
            self.overlay.or(self.committed)
        );
        assert_eq!(state.is_validating, self.current.is_some());
        assert_eq!(
            state.is_loading,
            self.current.is_some() && self.overlay.or(self.committed).is_none()
        );
        assert_eq!(state.is_mutating, self.writing());
        assert_eq!(state.is_optimistic, self.overlay.is_some());
        assert!(state.error.is_none(), "write failures are not read errors");
    }
}

type CommandResult = Result<(u32, CacheWrite<u32>), String>;

async fn exercise(policy: CancellationPolicy, steps: &[Step], seeded: bool) {
    let options = QueryOptions::default();
    let client = SwrClient::builder()
        .cancellation_policy(policy)
        .default_options(options.clone())
        .build(Arc::new(TestRuntime));
    let loader = Loader::new(&client);
    let binding = client.resource(Typed(loader.clone()));
    let mut model = Model::default();
    let mut handles = Vec::new();
    let mut loads = Vec::new();
    let mut commands = Vec::new();
    let check = |model: &Model, handles: &[QueryHandle<u32, String>]| {
        model.check(binding.peek().unwrap());
        for handle in handles {
            model.check(handle.snapshot());
        }
        assert_eq!(
            loader.starts() as usize,
            model.flights.len(),
            "{policy:?}: {steps:?}"
        );
        assert_eq!(
            loader.drops() as usize,
            model.flights.iter().filter(|f| f.ended).count(),
            "{policy:?}: {steps:?}"
        );
    };
    if seeded {
        // Register the loader without starting a read.
        binding.set(1);
        assert_eq!(*binding.fetch(ReadPolicy::CacheOnly).await.unwrap(), 1);
        model.committed = Some(1);
    } else {
        loads.push(Some(loader.gate()));
        handles.push(binding.subscribe(options.clone()));
        model.subscribers = 1;
        model.start(false);
    }
    settle().await;
    check(&model, &handles);

    for step in steps {
        // A cache miss would wait for a loader rather than return immediately.
        if matches!(step, Step::SwrHit) && model.overlay.or(model.committed).is_none() {
            continue;
        }
        let load = match *step {
            Step::Load(i, _) => model.select_load(i),
            _ => None,
        };
        let write = match *step {
            Step::Finish(i, _) => model.select_write(i),
            _ => None,
        };
        let outcome = if model.writing() {
            RevalidateOutcome::Deferred
        } else if model.current.is_some() {
            RevalidateOutcome::AlreadyInFlight
        } else {
            RevalidateOutcome::Started
        };
        model.apply(step, policy);
        // Queue before the public operation can construct a loader future.
        while loads.len() < model.flights.len() {
            loads.push(Some(loader.gate()));
        }
        match *step {
            Step::Subscribe(expired) => {
                let mut opts = options.clone();
                if expired {
                    opts.stale_time = Duration::ZERO;
                }
                handles.push(binding.subscribe(opts));
            }
            Step::Unsubscribe => {
                drop(handles.pop());
            }
            Step::Load(_, value) => {
                if let Some(i) = load {
                    loads[i].take().unwrap().send(Ok(value)).unwrap();
                }
            }
            Step::Refresh => {
                assert_eq!(binding.revalidate(), outcome);
            }
            Step::Invalidate => binding.invalidate(),
            Step::Set(value) => binding.set(value),
            Step::Begin(optimistic) => {
                let (tx, rx) = oneshot::channel::<CommandResult>();
                let mut command = Box::pin(binding.mutate(optimistic, async move {
                    rx.await.expect("command gate remains owned")
                }));
                pending(command.as_mut()).await;
                commands.push(Some((command, tx)));
            }
            Step::Finish(_, decision) => {
                if let Some(i) = write {
                    let (command, gate) = commands[i].take().unwrap();
                    if matches!(decision, Decision::Drop) {
                        drop(command);
                        assert!(
                            gate.send(Ok((i as u32, CacheWrite::KeepCommitted)))
                                .is_err()
                        );
                    } else {
                        let result = match decision {
                            Decision::Keep => Ok((i as u32, CacheWrite::KeepCommitted)),
                            Decision::Replace(v) => Ok((i as u32, CacheWrite::Replace(v))),
                            Decision::Invalidate => Ok((i as u32, CacheWrite::Invalidate)),
                            Decision::Fail => Err("write failed".to_owned()),
                            Decision::Drop => unreachable!(),
                        };
                        gate.send(result).unwrap();
                        let expected = if matches!(decision, Decision::Fail) {
                            Err("write failed".to_owned())
                        } else {
                            Ok(i as u32)
                        };
                        assert_eq!(
                            command.await,
                            expected,
                            "losers still return their own receipt"
                        );
                    }
                }
            }
            Step::SwrHit => {
                assert_eq!(
                    *binding
                        .fetch(ReadPolicy::StaleWhileRevalidate)
                        .await
                        .unwrap(),
                    model.overlay.or(model.committed).unwrap()
                );
            }
        }
        settle().await;
        // Canceled gates reject a late result. Detached KeepRunning loads stay
        // releasable and are deliberately included in out-of-order completions.
        for (i, flight) in model.flights.iter().enumerate() {
            if flight.ended {
                if let Some(gate) = loads[i].take() {
                    assert!(gate.send(Ok(99)).is_err(), "canceled load {i}");
                }
            }
        }
        check(&model, &handles);
    }
    // Drain commands through the same checked protocol, then finish detached
    // loads too. No live future is abandoned at the end of a generated trace.
    for (i, command) in commands.into_iter().enumerate() {
        if let Some((command, _gate)) = command {
            model.apply(&Step::Finish(i as u8, Decision::Drop), policy);
            while loads.len() < model.flights.len() {
                loads.push(Some(loader.gate()));
            }
            drop(command);
            settle().await;
            check(&model, &handles);
        }
    }
    for (i, gate) in loads.into_iter().enumerate() {
        if let Some(gate) = gate {
            if model.flights[i].ended {
                assert!(gate.send(Ok(99)).is_err());
            } else {
                model.apply(&Step::Load(i as u8, 99), policy);
                gate.send(Ok(99)).unwrap();
            }
            settle().await;
            check(&model, &handles);
        }
    }
    settle().await;
    assert_eq!(loader.starts(), loader.drops());
}

proptest! {
    #[test]
    fn traces_match_public_model(sequence in steps(), seeded in any::<bool>()) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time().start_paused(true).build().unwrap();
        runtime.block_on(async {
            for policy in [CancellationPolicy::KeepRunning, CancellationPolicy::CancelWhenUnused] {
                exercise(policy, &sequence, seeded).await;
            }
        });
    }
}

#[tokio::test(start_paused = true)]
async fn boundary_traces_match_public_model() {
    // Keep these short witnesses in addition to random traces: shrinking must
    // not be the only way we ever exercise the important overlap boundaries.
    let traces = [
        vec![
            Step::Subscribe(true),
            Step::Begin(Some(2)),
            Step::Begin(Some(3)),
            Step::Finish(1, Decision::Replace(4)),
            Step::Finish(0, Decision::Replace(5)),
            Step::Load(0, 9),
        ],
        vec![
            Step::Subscribe(true),
            Step::Begin(Some(2)),
            Step::Begin(None),
            Step::Finish(0, Decision::Invalidate),
            Step::Finish(1, Decision::Fail),
            Step::Load(1, 6),
            Step::Load(0, 9),
        ],
        vec![
            Step::Begin(Some(2)),
            Step::Refresh,
            Step::Begin(Some(3)),
            Step::Set(4),
            Step::Finish(1, Decision::Replace(5)),
            Step::Finish(0, Decision::Drop),
            Step::Load(0, 6),
        ],
        vec![
            Step::Subscribe(false),
            Step::Begin(Some(2)),
            Step::Invalidate,
            Step::Finish(0, Decision::Replace(3)),
            Step::Load(0, 4),
        ],
        vec![
            Step::Invalidate,
            Step::Begin(Some(2)),
            Step::Subscribe(false),
            Step::Finish(0, Decision::Replace(3)),
        ],
        vec![
            Step::Subscribe(true),
            Step::Begin(Some(2)),
            Step::Unsubscribe,
            Step::Finish(0, Decision::Keep),
            Step::Subscribe(false),
            Step::Load(1, 4),
        ],
        vec![
            Step::Subscribe(true),
            Step::SwrHit,
            Step::Unsubscribe,
            Step::Subscribe(false),
            Step::Load(1, 4),
            Step::Load(0, 9),
        ],
        vec![
            Step::Subscribe(false),
            Step::Begin(Some(2)),
            Step::Invalidate,
            Step::SwrHit,
            Step::Unsubscribe,
            Step::Finish(0, Decision::Replace(3)),
        ],
        vec![
            Step::Subscribe(false),
            Step::Refresh,
            Step::Unsubscribe,
            Step::Begin(None),
            Step::Subscribe(false),
            Step::Finish(0, Decision::Keep),
        ],
        vec![
            Step::Subscribe(false),
            Step::Begin(Some(2)),
            Step::Refresh,
            Step::Refresh,
            Step::Unsubscribe,
            Step::Finish(0, Decision::Invalidate),
            Step::Load(0, 4),
        ],
        vec![
            Step::Subscribe(true),
            Step::Invalidate,
            Step::Subscribe(false),
            Step::Load(0, 4),
            Step::Subscribe(false),
        ],
        vec![
            Step::Begin(Some(2)),
            Step::Finish(0, Decision::Fail),
            Step::Begin(Some(3)),
            Step::Finish(1, Decision::Drop),
            Step::Begin(Some(4)),
            Step::Finish(2, Decision::Keep),
        ],
        vec![
            Step::Refresh,
            Step::Begin(Some(2)),
            Step::Finish(0, Decision::Keep),
            Step::Load(1, 4),
            Step::Load(0, 9),
        ],
        vec![
            Step::Refresh,
            Step::Begin(Some(2)),
            Step::Finish(0, Decision::Replace(4)),
            Step::Load(0, 9),
        ],
        vec![
            Step::Refresh,
            Step::Begin(Some(2)),
            Step::Invalidate,
            Step::Finish(0, Decision::Replace(4)),
            Step::Load(1, 5),
            Step::Load(0, 9),
        ],
    ];
    for trace in &traces {
        for policy in [
            CancellationPolicy::KeepRunning,
            CancellationPolicy::CancelWhenUnused,
        ] {
            for seeded in [true, false] {
                exercise(policy, trace, seeded).await;
            }
        }
    }
}
