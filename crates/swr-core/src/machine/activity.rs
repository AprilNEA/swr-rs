//! A cache entry can accept a fetch result or arbitrate writes, never both.
//! A superseded loader may still be running outside the cache.

use tokio::sync::oneshot;

use super::write::MutationBatch;
use super::{Effect, EntryCore, Sequence, Transition};
use crate::{CancellationPolicy, QueryKey};

#[derive(Default)]
pub(super) enum Activity {
    #[default]
    Idle,
    /// Idle, but must revalidate even inside the freshness window.
    Invalidated,
    Fetching(InFlight),
    Mutating(MutationBatch),
}

/// Even a detached flight can be interrupted by a write. Its demand and
/// freshness obligation outlive the ticket that lets it commit.
pub(super) struct InFlight {
    pub(super) intent: Intent,
    pub(super) invalidated: bool,
    pub(super) signal: Option<oneshot::Sender<()>>,
}

/// Coalescing takes the stronger intent: a consumer cannot downgrade a
/// background request when joining it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Intent {
    Consumer,
    Background,
}

impl EntryCore {
    pub(super) fn is_idle(&self) -> bool {
        matches!(self.activity, Activity::Idle | Activity::Invalidated)
    }

    pub(super) fn has_consumers(&self) -> bool {
        self.is_active() || self.waiters != 0
    }

    pub(super) fn is_mutating(&self) -> bool {
        matches!(self.activity, Activity::Mutating(_))
    }

    /// The current entry sequence is the only sequence that can commit.
    pub(super) fn inflight(&self) -> Option<Sequence> {
        matches!(self.activity, Activity::Fetching(_)).then_some(self.seq)
    }

    /// Join or start a read. Only a newly issued flight returns a sequence.
    pub(super) fn start_fetch(
        &mut self,
        key: &QueryKey,
        intent: Intent,
        ctx: &mut Transition,
    ) -> Option<Sequence> {
        let invalidated = match &mut self.activity {
            Activity::Idle => false,
            Activity::Invalidated => true,
            Activity::Fetching(flight) => {
                ctx.reads.deduplicated = ctx.reads.deduplicated.saturating_add(1);
                flight.intent = flight.intent.max(intent);
                return None;
            }
            Activity::Mutating(_) => return None,
        };
        let fetcher = self.fetcher.clone()?;
        let (signal, cancel) = match self.cancellation_policy {
            CancellationPolicy::KeepRunning => (None, None),
            CancellationPolicy::CancelWhenUnused => {
                let (signal, receiver) = oneshot::channel();
                (Some(signal), Some(receiver))
            }
        };
        ctx.reads.inflight += 1;
        self.activity = Activity::Fetching(InFlight {
            intent,
            invalidated,
            signal,
        });
        let seq = self.seq.advance();
        ctx.effects.push(Effect::StartFetch {
            flight: super::Flight {
                entry: self.id(key),
                seq,
            },
            fetcher,
            cancel,
        });
        ctx.mark_notify(key);
        Some(seq)
    }

    pub(super) fn cancel_unused(&mut self, ctx: &mut Transition) -> bool {
        if self.has_consumers()
            || !matches!(
                self.activity,
                Activity::Fetching(InFlight {
                    signal: Some(_),
                    intent: Intent::Consumer,
                    ..
                })
            )
        {
            return false;
        }
        // An aborted refresh did not establish freshness or publish an error.
        self.seq.advance();
        self.replace_activity(Activity::Invalidated, ctx);
        true
    }

    /// Release a retired flight's cancellation signal only after unlocking.
    pub(super) fn replace_activity(&mut self, next: Activity, ctx: &mut Transition) {
        if let Activity::Fetching(flight) = std::mem::replace(&mut self.activity, next) {
            ctx.reads.inflight -= 1;
            if let Some(signal) = flight.signal {
                ctx.effects.push(Effect::ReleaseSignal(signal));
            }
        }
    }
}
