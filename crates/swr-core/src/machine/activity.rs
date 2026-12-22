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

pub(super) enum InFlight {
    Detached,
    Cancellable {
        signal: oneshot::Sender<()>,
        intent: Intent,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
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

    pub(super) fn start_fetch(&mut self, key: &QueryKey, ctx: &mut Transition) -> Option<Sequence> {
        if !self.is_idle() {
            return None;
        }
        let fetcher = self.fetcher.clone()?;
        let (flight, cancel) = match self.cancellation_policy {
            CancellationPolicy::KeepRunning => (InFlight::Detached, None),
            CancellationPolicy::CancelWhenUnused => {
                let (signal, receiver) = oneshot::channel();
                let intent = if self.has_consumers() {
                    Intent::Consumer
                } else {
                    Intent::Background
                };
                (InFlight::Cancellable { signal, intent }, Some(receiver))
            }
        };
        // The new flight converges any outstanding invalidation.
        self.activity = Activity::Fetching(flight);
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

    pub(super) fn retain_in_background(&mut self) {
        if let Activity::Fetching(InFlight::Cancellable { intent, .. }) = &mut self.activity {
            *intent = Intent::Background;
        }
    }

    pub(super) fn cancel_unused(&mut self, ctx: &mut Transition) -> bool {
        if self.has_consumers()
            || !matches!(
                self.activity,
                Activity::Fetching(InFlight::Cancellable {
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
        if let Activity::Fetching(InFlight::Cancellable { signal, .. }) =
            std::mem::replace(&mut self.activity, next)
        {
            ctx.effects.push(Effect::ReleaseFetchSignal(signal));
        }
    }
}
