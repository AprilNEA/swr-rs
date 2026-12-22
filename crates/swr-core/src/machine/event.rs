//! Messages exchanged between the cache and its async executor.

use std::sync::Arc;

use tokio::sync::{oneshot, watch};

use super::{Invalidation, MutationResult, MutationToken};
use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::{Instant, QueryKey, QueryOptions, ReadPolicy, Snapshot, SwrEvent};

/// Timer classes scheduled by the machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TimerKind {
    /// Entry removal countdown.
    Gc,
    /// Background refresh tick.
    Refresh,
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

/// Sequences restart after GC, so the sequence alone cannot identify a flight.
pub(crate) struct Flight {
    pub(super) key: QueryKey,
    pub(super) incarnation: u64,
    pub(super) seq: u64,
}

/// Inputs to the synchronous state machine.
pub(crate) enum Event {
    Read {
        query: Registration,
        policy: ReadPolicy,
    },
    Subscribe(Registration),
    /// A `QueryHandle` was dropped. `sub_id` identifies which subscriber's
    /// options leave the aggregate.
    Unsubscribe {
        key: QueryKey,
        sub_id: u64,
    },
    /// A direct read stopped waiting, possibly after its entry was rebuilt.
    WaiterDropped {
        key: QueryKey,
        incarnation: u64,
    },
    /// A waiting read needs another flight, without adding background intent.
    WaitPoke {
        key: QueryKey,
    },
    /// Manual revalidation (`handle.revalidate()` / `client.revalidate(key)`).
    RevalidateRequested {
        key: QueryKey,
    },
    /// A completed flight, successful or not, is subject to the same race checks.
    Commit {
        flight: Flight,
        result: Result<ErasedValue, ErasedValue>,
    },
    /// Synchronous local write (`client.set`).
    MutateSet {
        key: QueryKey,
        value: ErasedValue,
    },
    /// An async mutation begins; yields a [`MutationToken`].
    MutateBegin {
        key: QueryKey,
        optimistic: Option<ErasedValue>,
    },
    /// A mutation finished or its future was dropped. Only the latest
    /// ticket can change cache data or decide on a closing revalidation.
    MutateEnd {
        token: MutationToken,
        result: MutationResult,
        revalidate: bool,
    },
    /// Mark one entry, one resource family, or a cross-type prefix stale.
    Invalidate(Invalidation),
    /// Environment event broadcast (focus / online).
    Broadcast {
        ev: SwrEvent,
    },
    /// A scheduled timer fired. Stale generations are ignored.
    TimerFired {
        key: QueryKey,
        kind: TimerKind,
        generation: u64,
    },
}

/// Output side effects. Executed strictly in order, outside the
/// lock.
pub(crate) enum Effect {
    /// Run the loader and return its result with the original flight identity.
    StartFetch {
        flight: Flight,
        fetcher: ErasedFetcher,
        cancel: Option<oneshot::Receiver<()>>,
    },
    /// Drop a retired flight signal outside the state lock. A pending task
    /// observes channel closure and aborts; a completed task needs no message.
    ReleaseFetchSignal(oneshot::Sender<()>),
    /// Send at most one snapshot per key, after all `StartFetch` effects.
    Notify {
        tx: Arc<watch::Sender<Snapshot>>,
        snapshot: Snapshot,
    },
    /// Spawn: sleep until `at`, then feed `TimerFired { key, kind, generation }` back.
    ScheduleTimer {
        key: QueryKey,
        kind: TimerKind,
        at: Instant,
        generation: u64,
    },
}

impl std::fmt::Debug for Effect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StartFetch { flight, .. } => f
                .debug_struct("StartFetch")
                .field("key", &flight.key)
                .field("seq", &flight.seq)
                .finish_non_exhaustive(),
            Self::ReleaseFetchSignal(_) => f.write_str("ReleaseFetchSignal"),
            Self::Notify { snapshot, .. } => f
                .debug_struct("Notify")
                .field("snapshot", snapshot)
                .finish_non_exhaustive(),
            Self::ScheduleTimer {
                key,
                kind,
                at,
                generation,
            } => f
                .debug_struct("ScheduleTimer")
                .field("key", key)
                .field("kind", kind)
                .field("at", at)
                .field("generation", generation)
                .finish(),
        }
    }
}

/// What a `Read` returns to the caller.
pub(crate) enum ReadOutcome {
    /// A snapshot the caller can use immediately.
    Ready(Snapshot),
    /// Enter the wait loop until `data_seq >= target` or
    /// `error_seq >= target`.
    Wait {
        target: u64,
        /// Present only when consumer cancellation is enabled.
        incarnation: Option<u64>,
        rx: watch::Receiver<Snapshot>,
    },
    /// Nothing cached and no fetcher to run.
    NoFetcher,
}

/// Per-event return value for the caller.
pub(crate) enum Outcome {
    /// Nothing to return.
    None,
    /// Result of a `Read`.
    Read(ReadOutcome),
    /// Result of a `Subscribe`.
    Subscribed {
        sub_id: u64,
        rx: watch::Receiver<Snapshot>,
    },
    /// Result of a `MutateBegin`.
    Mutation(MutationToken),
}

/// Outcome and deferred effects of a single transition.
pub(crate) struct HandleOutput {
    pub outcome: Outcome,
    pub effects: Vec<Effect>,
}
