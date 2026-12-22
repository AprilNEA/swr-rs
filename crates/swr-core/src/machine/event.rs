//! Commands and effects exchanged between the cache and its async executor.

use std::sync::Arc;

use tokio::sync::{oneshot, watch};

use super::activity::Intent;
use super::{
    EntryId, GcGeneration, Inner, Invalidation, MutationResult, MutationToken, RefreshGeneration,
    Sequence, SubscriptionId, Transition,
};
use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::{Instant, QueryKey, QueryOptions, ReadPolicy, RevalidateOutcome, Snapshot, SwrEvent};

/// Each input has one result type, but shares the same transition boundary.
pub(crate) trait Command {
    type Output;
    fn apply(self, inner: &mut Inner, ctx: &mut Transition) -> Self::Output;
}

pub(crate) struct HandleOutput<T = ()> {
    pub outcome: T,
    pub effects: Vec<Effect>,
    pub retired: super::Retired,
}

/// What a read or subscription can register on the shared entry.
pub(crate) struct Registration {
    pub key: QueryKey,
    /// Observers leave the existing loader in place.
    pub fetcher: Option<ErasedFetcher>,
    /// Only an explicit comparator replaces the stored one.
    pub compare: Option<ErasedCompare>,
    pub opts: QueryOptions,
}

pub(crate) struct Read {
    pub query: Registration,
    pub policy: ReadPolicy,
}

pub(crate) enum ReadOutcome {
    Ready(Snapshot),
    /// Wait for a commit or fetch failure at or beyond `target`.
    Wait {
        target: Sequence,
        entry: EntryId,
        /// Only registered consumers need to release a waiter on drop.
        waiter: Option<WaiterToken>,
        rx: watch::Receiver<Snapshot>,
    },
    NoFetcher,
}

/// A registered waiter can be released exactly once, even after a rebuild.
pub(crate) struct WaiterToken(pub(super) EntryId);

impl Command for Read {
    type Output = ReadOutcome;

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) -> Self::Output {
        inner.on_read(self.query, self.policy, ctx)
    }
}

pub(crate) struct Subscribe(pub Registration);

pub(crate) struct Subscription {
    pub sub_id: SubscriptionId,
    pub rx: watch::Receiver<Snapshot>,
}

impl Command for Subscribe {
    type Output = Subscription;

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) -> Self::Output {
        inner.on_subscribe(self.0, ctx)
    }
}

/// Explicit refresh has a scheduling result; a waiter poke never does.
pub(crate) struct Revalidate(pub QueryKey);

impl Command for Revalidate {
    type Output = RevalidateOutcome;

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) -> Self::Output {
        match inner.entries.get_mut(&self.0) {
            Some(entry) => entry.revalidate(&self.0, ctx),
            None => RevalidateOutcome::NoEntry,
        }
    }
}

pub(crate) struct BeginMutation {
    pub key: QueryKey,
    pub optimistic: Option<ErasedValue>,
}

impl Command for BeginMutation {
    type Output = MutationToken;

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) -> Self::Output {
        inner.on_mutate_begin(self.key, self.optimistic, ctx)
    }
}

/// Sequences restart after GC, so the sequence alone cannot identify a flight.
pub(crate) struct Flight {
    pub(super) entry: EntryId,
    pub(super) seq: Sequence,
}

#[derive(Debug)]
pub(crate) struct TimerToken {
    pub(super) entry: EntryId,
    pub(super) kind: TimerKind,
}

#[derive(Debug)]
pub(super) enum TimerKind {
    Gc(GcGeneration),
    Refresh(RefreshGeneration),
}

/// Inputs that do not return a value to the caller.
pub(crate) enum Event {
    Unsubscribe {
        key: QueryKey,
        sub_id: SubscriptionId,
    },
    WaiterDropped(WaiterToken),
    /// Request another flight without adding background intent.
    WaitPoke(EntryId, super::SnapshotVersion),
    MutateSet {
        key: QueryKey,
        value: ErasedValue,
    },
    /// Both completion and cancellation consume the original ticket.
    MutateEnd {
        token: MutationToken,
        result: MutationResult,
        revalidate: bool,
    },
    Invalidate(Invalidation),
    Broadcast {
        ev: SwrEvent,
    },
    TimerFired(TimerToken),
}

impl Command for Event {
    type Output = ();

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) {
        match self {
            Self::Unsubscribe { key, sub_id } => inner.on_unsubscribe(&key, sub_id, ctx),
            Self::WaiterDropped(WaiterToken(entry)) => {
                if let Some(e) = inner.current_entry(&entry) {
                    e.waiters -= 1;
                    ctx.mark_touched(&entry.key);
                }
            }
            Self::WaitPoke(entry, observed) => {
                // A commit may still be between applying and publishing. A
                // waiter observing an older snapshot must not restart it.
                if let Some(e) = inner
                    .current_entry(&entry)
                    .filter(|e| e.snap_version == observed)
                {
                    if e.start_fetch(&entry.key, Intent::Consumer, ctx).is_some() {
                        ctx.mark_touched(&entry.key);
                    }
                }
            }
            Self::MutateSet { key, value } => inner.on_mutate_set(&key, value, ctx),
            Self::MutateEnd {
                token,
                result,
                revalidate,
            } => inner.on_mutate_end(token, result, revalidate, ctx),
            Self::Invalidate(scope) => inner.on_invalidate(scope, ctx),
            Self::Broadcast { ev } => inner.on_broadcast(ev, ctx),
            Self::TimerFired(token) => inner.on_timer(&token, ctx),
        }
    }
}

/// Executed strictly in order, outside the lock.
pub(crate) enum Effect {
    StartFetch {
        flight: Flight,
        fetcher: ErasedFetcher,
        cancel: Option<oneshot::Receiver<()>>,
    },
    /// A pending task observes channel closure and aborts; a completed task
    /// needs no message. Neither may be woken inside the state lock.
    ReleaseSignal(oneshot::Sender<()>),
    /// One merged snapshot per key, after all `StartFetch` effects.
    Notify {
        tx: Arc<watch::Sender<Snapshot>>,
        snapshot: Snapshot,
    },
    /// Return the same opaque token when the deadline expires.
    ScheduleTimer {
        token: TimerToken,
        at: Instant,
        cancel: oneshot::Receiver<()>,
    },
}

impl std::fmt::Debug for Effect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StartFetch { flight, .. } => f
                .debug_struct("StartFetch")
                .field("entry", &flight.entry)
                .field("seq", &flight.seq)
                .finish_non_exhaustive(),
            Self::ReleaseSignal(_) => f.write_str("ReleaseSignal"),
            Self::Notify { snapshot, .. } => f
                .debug_struct("Notify")
                .field("snapshot", snapshot)
                .finish_non_exhaustive(),
            Self::ScheduleTimer { token, at, .. } => f
                .debug_struct("ScheduleTimer")
                .field("token", token)
                .field("at", at)
                .finish(),
        }
    }
}
