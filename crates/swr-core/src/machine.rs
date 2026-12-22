//! The sans-io state machine `Inner`.
//!
//! `Inner` handles events synchronously and returns [`Effect`]s. The async
//! shell in [`crate::client`] runs loaders, publishes snapshots, and schedules
//! timers outside the lock. Structural sharing compares values under the lock.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, watch};

use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::key::QueryKey;
use crate::options::QueryOptions;
use crate::snapshot::Snapshot;
use crate::{CancellationPolicy, Instant};

mod event;
mod lifecycle;
mod read;
#[cfg(test)]
mod tests;
mod write;

pub(crate) use event::{Effect, Event, HandleOutput, Outcome, ReadOutcome, Registration};
use event::{Flight, TimerKind};
use read::Revalidation;
pub(crate) use write::{Invalidation, MutationResult, MutationToken};

/// Option aggregation across active subscribers plus the latest read.
#[derive(Default)]
struct EntryOptions {
    subs: HashMap<u64, QueryOptions>,
    /// `gc_time` from the most recent `Read`/`Subscribe` touch.
    /// Subscriptions are included so a sole subscriber's
    /// `gc_time` still applies after it unsubscribes.
    last_touch_gc_time: Option<Duration>,
}

impl EntryOptions {
    /// Max of active subscribers and the latest touch.
    fn gc_time(&self, default_gc: Duration) -> Duration {
        self.subs
            .values()
            .map(|o| o.gc_time)
            .chain(self.last_touch_gc_time)
            .max()
            .unwrap_or(default_gc)
    }

    /// Min non-`None` interval among active subscribers.
    fn refresh_interval(&self) -> Option<Duration> {
        self.subs.values().filter_map(|o| o.refresh_interval).min()
    }

    /// Broadcast/refresh side: min `stale_time` among active subscribers.
    fn min_stale_time(&self, default_stale: Duration) -> Duration {
        self.subs
            .values()
            .map(|o| o.stale_time)
            .min()
            .unwrap_or(default_stale)
    }

    /// Enabled if any active subscriber enables it.
    fn any_on_focus(&self) -> bool {
        self.subs.values().any(|o| o.revalidate_on_focus)
    }

    /// Enabled if any active subscriber enables it.
    fn any_on_online(&self) -> bool {
        self.subs.values().any(|o| o.revalidate_on_online)
    }

    /// Min focus throttle among active subscribers (the most eager
    /// subscriber wins).
    fn min_focus_throttle(&self, default_throttle: Duration) -> Duration {
        self.subs
            .values()
            .map(|o| o.focus_throttle)
            .min()
            .unwrap_or(default_throttle)
    }
}

/// One cache entry.
struct EntryCore {
    /// Distinguishes this entry from earlier entries under the same key.
    /// After GC, a late response may have the same sequence as a new flight.
    incarnation: u64,

    // ---- committed values (independent of the display overlay) ----
    data: Option<ErasedValue>,
    error: Option<ErasedValue>,
    data_seq: u64,
    error_seq: u64,
    updated_at: Option<Instant>,

    // ---- race control ----
    seq: u64,
    inflight: Option<u64>,
    cancel: Option<oneshot::Sender<()>>,
    cancellation_policy: CancellationPolicy,
    waiters: usize,
    background_intent: bool,
    mutation_active: usize,
    /// Entry sequence at invalidation, to distinguish marks made before
    /// the latest mutation from those made while it was running.
    invalidated_at: Option<u64>,
    optimistic: Option<ErasedValue>,
    revalidate_after_mutation: bool,

    // ---- lifecycle ----
    gc_gen: u64,
    refresh_gen: u64,
    /// Focus-triggered revalidation is suppressed until this instant
    /// (SWR's `focusThrottleInterval`). Re-armed on each accepted focus event.
    focus_blocked_until: Option<Instant>,

    // ---- behavior ----
    fetcher: Option<ErasedFetcher>,
    /// Structural-sharing comparator: decides only whether the
    /// stored `Arc` is kept on an equal commit; never affects seq or notify.
    compare: Option<ErasedCompare>,
    opts: EntryOptions,

    // ---- notification ----
    /// Monotonic snapshot version; lets the shell drop watch sends that would
    /// run behind a newer snapshot published by a racing commit.
    snap_version: u64,
    tx: Arc<watch::Sender<Snapshot>>,
}

impl EntryCore {
    fn new(incarnation: u64, cancellation_policy: CancellationPolicy) -> Self {
        let (tx, _) = watch::channel(Snapshot::empty());
        Self {
            incarnation,
            data: None,
            error: None,
            data_seq: 0,
            error_seq: 0,
            updated_at: None,
            seq: 0,
            inflight: None,
            cancel: None,
            cancellation_policy,
            waiters: 0,
            background_intent: false,
            mutation_active: 0,
            invalidated_at: None,
            optimistic: None,
            revalidate_after_mutation: false,
            gc_gen: 0,
            refresh_gen: 0,
            focus_blocked_until: None,
            fetcher: None,
            compare: None,
            opts: EntryOptions::default(),
            snap_version: 0,
            tx: Arc::new(tx),
        }
    }

    fn can_start_fetch(&self) -> bool {
        self.fetcher.is_some() && self.mutation_active == 0 && self.inflight.is_none()
    }

    /// An unrepresentable deadline (`updated_at +
    /// stale_time` overflows, e.g. `QueryOptions::immutable()`) means the
    /// entry never goes stale by time.
    fn is_stale(&self, stale_time: Duration, now: Instant) -> bool {
        self.optimistic.is_some()
            || self.invalidated_at.is_some()
            || self.updated_at.is_none_or(|t| {
                t.checked_add(stale_time)
                    .is_some_and(|deadline| now >= deadline)
            })
    }

    fn is_active(&self) -> bool {
        !self.opts.subs.is_empty()
    }

    /// Fence off a late result and release the cancellation signal outside the lock.
    fn discard_flight(&mut self, ctx: &mut Transition) {
        self.seq += 1;
        self.inflight = None;
        self.release_signal(ctx);
    }

    fn release_signal(&mut self, ctx: &mut Transition) {
        if let Some(cancel) = self.cancel.take() {
            ctx.effects.push(Effect::ReleaseFetchSignal(cancel));
        }
        self.background_intent = false;
    }

    fn displayed(&self) -> Option<&ErasedValue> {
        self.optimistic.as_ref().or(self.data.as_ref())
    }

    /// Entry is idle: eligible for the GC countdown.
    fn is_quiescent(&self) -> bool {
        !self.is_active()
            && self.waiters == 0
            && self.mutation_active == 0
            && self.inflight.is_none()
    }

    fn build_snapshot(&self, version: u64) -> Snapshot {
        Snapshot {
            data: self.displayed().cloned(),
            is_optimistic: self.optimistic.is_some(),
            error: self.error.clone(),
            data_seq: self.data_seq,
            error_seq: self.error_seq,
            inflight: self.inflight,
            is_mutating: self.mutation_active > 0,
            updated_at: self.updated_at,
            version,
        }
    }

    /// Snapshot of the current state without consuming a notify version.
    fn snapshot_now(&self) -> Snapshot {
        self.build_snapshot(self.snap_version)
    }
}

/// Per-`handle()` working set: effects plus ordered, deduplicated key marks.
struct Transition {
    now: Instant,
    effects: Vec<Effect>,
    /// Keys needing a `Notify`; flushed as one merged send per key,
    /// after all `StartFetch` effects.
    notify: Vec<QueryKey>,
    /// Keys the event touched; the GC post-rule runs over these.
    touched: Vec<QueryKey>,
    /// Keys whose refresh scheduling basis changed; the refresh post-rule
    /// runs over these.
    refresh_changed: Vec<QueryKey>,
}

impl Transition {
    fn new(now: Instant) -> Self {
        Self {
            now,
            effects: Vec::new(),
            notify: Vec::new(),
            touched: Vec::new(),
            refresh_changed: Vec::new(),
        }
    }

    fn mark(keys: &mut Vec<QueryKey>, key: &QueryKey) {
        if !keys.contains(key) {
            keys.push(key.clone());
        }
    }

    fn mark_notify(&mut self, key: &QueryKey) {
        Self::mark(&mut self.notify, key);
    }

    fn mark_touched(&mut self, key: &QueryKey) {
        Self::mark(&mut self.touched, key);
    }

    fn mark_refresh_changed(&mut self, key: &QueryKey) {
        Self::mark(&mut self.refresh_changed, key);
    }
}

/// The state machine. One instance behind the client's single lock.
pub(crate) struct Inner {
    entries: HashMap<QueryKey, EntryCore>,
    defaults: QueryOptions,
    next_sub_id: u64,
    /// Incarnation counter for newly created entries.
    next_incarnation: u64,
    cancellation_policy: CancellationPolicy,
}

impl Inner {
    #[cfg(test)]
    fn new(defaults: QueryOptions) -> Self {
        Self::with_cancellation_policy(defaults, CancellationPolicy::KeepRunning)
    }

    pub(crate) fn with_cancellation_policy(
        defaults: QueryOptions,
        cancellation_policy: CancellationPolicy,
    ) -> Self {
        Self {
            entries: HashMap::new(),
            defaults,
            next_sub_id: 0,
            next_incarnation: 0,
            cancellation_policy,
        }
    }

    /// No creation, registration, GC touch or other effects.
    pub(crate) fn peek(&self, key: &QueryKey) -> Option<Snapshot> {
        self.entries.get(key).map(EntryCore::snapshot_now)
    }

    /// Mutation entry point: feed one event, get the outcome plus effects.
    /// Pure and synchronous; the caller executes effects in order
    /// outside the lock.
    pub(crate) fn handle(&mut self, ev: Event, now: Instant) -> HandleOutput {
        let mut ctx = Transition::new(now);
        let outcome = match ev {
            Event::Read { query, policy } => Outcome::Read(self.on_read(query, policy, &mut ctx)),
            Event::Subscribe(query) => self.on_subscribe(query, &mut ctx),
            Event::Unsubscribe { key, sub_id } => {
                self.on_unsubscribe(&key, sub_id, &mut ctx);
                Outcome::None
            }
            Event::WaiterDropped { key, incarnation } => {
                if let Some(e) = self
                    .entries
                    .get_mut(&key)
                    .filter(|e| e.incarnation == incarnation)
                {
                    debug_assert!(e.waiters > 0);
                    e.waiters -= 1;
                    ctx.mark_touched(&key);
                }
                Outcome::None
            }
            Event::WaitPoke { key } => {
                self.on_revalidate_requested(&key, Revalidation::Waiter, &mut ctx);
                Outcome::None
            }
            Event::RevalidateRequested { key } => {
                self.on_revalidate_requested(&key, Revalidation::Manual, &mut ctx);
                Outcome::None
            }
            Event::Commit { flight, result } => {
                self.on_commit(&flight, result, &mut ctx);
                Outcome::None
            }
            Event::MutateSet { key, value } => {
                self.on_mutate_set(&key, value, &mut ctx);
                Outcome::None
            }
            Event::MutateBegin { key, optimistic } => {
                self.on_mutate_begin(key, optimistic, &mut ctx)
            }
            Event::MutateEnd {
                token,
                result,
                revalidate,
            } => {
                self.on_mutate_end(token, result, revalidate, &mut ctx);
                Outcome::None
            }
            Event::Invalidate(scope) => {
                self.on_invalidate(scope, &mut ctx);
                Outcome::None
            }
            Event::Broadcast { ev } => {
                self.on_broadcast(ev, &mut ctx);
                Outcome::None
            }
            Event::TimerFired {
                key,
                kind,
                generation,
            } => {
                match kind {
                    TimerKind::Gc => self.on_timer_gc(&key, generation),
                    TimerKind::Refresh => self.on_timer_refresh(&key, generation, &mut ctx),
                }
                Outcome::None
            }
        };
        self.post_rules(&mut ctx);
        self.flush_notifies(&mut ctx);
        HandleOutput {
            outcome,
            effects: ctx.effects,
        }
    }

    /// Fetch-or-create with a fresh incarnation on insert.
    fn entry_or_create(&mut self, key: &QueryKey) -> &mut EntryCore {
        self.entries.entry(key.clone()).or_insert_with(|| {
            let incarnation = self.next_incarnation;
            self.next_incarnation += 1;
            EntryCore::new(incarnation, self.cancellation_policy)
        })
    }

    /// Append one merged `Notify` per marked key, after every
    /// `StartFetch` in the batch.
    fn flush_notifies(&mut self, ctx: &mut Transition) {
        for key in std::mem::take(&mut ctx.notify) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            e.snap_version += 1;
            let snapshot = e.build_snapshot(e.snap_version);
            ctx.effects.push(Effect::Notify {
                tx: Arc::clone(&e.tx),
                snapshot,
            });
        }
    }

    /// Test hook: force-remove an entry, simulating a completed GC.
    #[cfg(test)]
    pub(crate) fn remove_entry_for_test(&mut self, key: &QueryKey) -> Option<oneshot::Sender<()>> {
        self.entries
            .remove(key)
            .and_then(|mut entry| entry.cancel.take())
    }
}
