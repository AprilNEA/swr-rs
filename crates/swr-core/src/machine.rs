//! The sans-io state machine `Inner`.
//!
//! `Inner` handles events synchronously and returns [`Effect`]s. The async
//! shell in [`crate::client`] runs loaders, publishes snapshots, and schedules
//! timers outside the lock. User equality runs outside the lock, then a commit rechecks its ticket.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::key::QueryKey;
use crate::options::QueryOptions;
use crate::snapshot::Snapshot;
use crate::{CancellationPolicy, Instant};

mod activity;
mod content;
mod event;
mod flight;
mod identity;
mod idle;
mod lifecycle;
mod read;
#[cfg(test)]
mod tests;
mod write;

use activity::Activity;
use content::Content;
pub(crate) use event::Flight;
pub(crate) use event::{
    BeginMutation, Command, Effect, Event, HandleOutput, Read, ReadOutcome, Registration,
    Revalidate, Subscribe, Subscription, TimerToken, WaiterToken,
};
pub(crate) use flight::{Commit, Interrupted};
pub(crate) use identity::{EntryId, Sequence, SnapshotVersion, SubscriptionId};
use identity::{GcGeneration, Incarnation, RefreshGeneration};
use idle::IdleQueue;
pub(crate) use write::{Invalidation, MutationResult, MutationToken};

/// Option aggregation across active subscribers plus the latest read.
#[derive(Default)]
struct EntryOptions {
    subs: HashMap<SubscriptionId, QueryOptions>,
    /// Multiplicity of each positive interval; mounting an observer must not
    /// scan the entire subscriber set to discover that nothing changed.
    intervals: BTreeMap<Duration, usize>,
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

    fn subscribe(&mut self, id: SubscriptionId, opts: QueryOptions) {
        if let Some(d) = opts.refresh_interval.filter(|d| !d.is_zero()) {
            *self.intervals.entry(d).or_default() += 1;
        }
        self.subs.insert(id, opts);
    }

    fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        let Some(opts) = self.subs.remove(&id) else {
            return false;
        };
        if let Some(d) = opts.refresh_interval.filter(|d| !d.is_zero()) {
            let count = self.intervals.get_mut(&d).expect("registered interval");
            *count -= 1;
            if *count == 0 {
                self.intervals.remove(&d);
            }
        }
        true
    }

    fn refresh_interval(&self) -> Option<Duration> {
        self.intervals.first_key_value().map(|(&d, _)| d)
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
    incarnation: Incarnation,
    prefix_hint: write::PrefixHint,
    content: Content,
    activity: Activity,
    seq: Sequence,
    /// Last unexpectedly dropped flight. Survives coalesced watch updates.
    interrupted: Sequence,
    cancellation_policy: CancellationPolicy,
    waiters: usize,
    idle: Option<idle::Idle>,
    refresh_gen: RefreshGeneration,
    refresh: Option<lifecycle::RefreshTimer>,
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
    snap_version: SnapshotVersion,
    tx: Arc<watch::Sender<Snapshot>>,
}

impl EntryCore {
    fn new(
        key: &QueryKey,
        incarnation: Incarnation,
        cancellation_policy: CancellationPolicy,
    ) -> Self {
        let (tx, _) = watch::channel(Snapshot::empty());
        Self {
            incarnation,
            prefix_hint: key
                .segments()
                .first()
                .map(write::PrefixHint::of)
                .unwrap_or_default(),
            content: Content::default(),
            activity: Activity::Idle,
            seq: Sequence::default(),
            interrupted: Sequence::default(),
            cancellation_policy,
            waiters: 0,
            idle: None,
            refresh_gen: RefreshGeneration::default(),
            refresh: None,
            focus_blocked_until: None,
            fetcher: None,
            compare: None,
            opts: EntryOptions::default(),
            snap_version: SnapshotVersion::default(),
            tx: Arc::new(tx),
        }
    }

    fn id(&self, key: &QueryKey) -> EntryId {
        EntryId {
            key: key.clone(),
            incarnation: self.incarnation,
        }
    }

    /// An unrepresentable deadline (`updated_at +
    /// stale_time` overflows, e.g. `QueryOptions::immutable()`) means the
    /// entry never goes stale by time.
    fn is_stale(&self, stale_time: Duration, now: Instant) -> bool {
        self.content.optimistic.is_some() || self.committed_stale(stale_time, now)
    }

    fn committed_stale(&self, stale_time: Duration, now: Instant) -> bool {
        self.is_invalidated()
            || self.content.updated_at().is_none_or(|t| {
                t.checked_add(stale_time)
                    .is_some_and(|deadline| now >= deadline)
            })
    }

    fn is_active(&self) -> bool {
        !self.opts.subs.is_empty()
    }

    fn is_quiescent(&self) -> bool {
        !self.has_consumers() && self.is_idle()
    }

    fn notify(&mut self, ctx: &mut Transition) {
        self.snap_version.advance();
        ctx.effects.push(Effect::Notify {
            tx: Arc::clone(&self.tx),
            snapshot: self.snapshot_now(),
        });
    }
}

/// Dropping the last reference can run arbitrary user code, including a
/// captured handle's `Unsubscribe`. Move ownership across the lock boundary
/// even on a discarded result, cache-only miss, or batch of expirations.
#[derive(Default)]
pub(crate) struct Retired {
    fetcher: Option<ErasedFetcher>,
    compare: Option<ErasedCompare>,
    entries: Vec<EntryCore>,
    values: Vec<ErasedValue>,
}

/// Updated at the two flight transitions, not by scanning the table.
#[derive(Clone, Copy, Default)]
struct ReadCounts {
    inflight: usize,
    deduplicated: u64,
}

/// Per-`handle()` working set: effects plus ordered, deduplicated key marks.
pub(crate) struct Transition {
    reads: ReadCounts,
    now: Instant,
    retired: Retired,
    effects: Vec<Effect>,
    /// Keys needing a `Notify`; flushed as one merged send per key,
    /// after all `StartFetch` effects.
    notify: Vec<QueryKey>,
    /// Keys the event touched; the GC post-rule runs over these.
    touched: Vec<QueryKey>,
    /// Keys whose refresh scheduling basis changed; the refresh post-rule
    /// runs over these.
    refresh_changed: Vec<QueryKey>,
    /// Only a completed flight (one per command) restarts the polling period.
    restart_refresh: Option<QueryKey>,
}

impl Transition {
    fn new(now: Instant, reads: ReadCounts) -> Self {
        Self {
            reads,
            now,
            retired: Retired::default(),
            effects: Vec::new(),
            notify: Vec::new(),
            touched: Vec::new(),
            refresh_changed: Vec::new(),
            restart_refresh: None,
        }
    }

    fn mark(keys: &mut Vec<QueryKey>, key: &QueryKey) {
        // A command targets one entry or visits each entry once in map order.
        // Repeated marks (e.g. invalidate + start_fetch) are adjacent. The
        // cancellation post-rule can only add a mark for a single-key change.
        // Scanning every prior mark would make prefix invalidation quadratic.
        if keys.last() != Some(key) {
            keys.push(key.clone());
        }
    }

    fn mark_notify(&mut self, key: &QueryKey) {
        Self::mark(&mut self.notify, key);
    }

    fn mark_touched(&mut self, key: &QueryKey) {
        Self::mark(&mut self.touched, key);
    }

    fn restart_refresh(&mut self, key: &QueryKey) {
        self.restart_refresh = Some(key.clone());
        self.mark_refresh_changed(key);
    }
    fn mark_refresh_changed(&mut self, key: &QueryKey) {
        Self::mark(&mut self.refresh_changed, key);
    }
}

/// The state machine. One instance behind the client's single lock.
pub(crate) struct Inner {
    idle: IdleQueue,
    // Only populated if the executor discards an armed polling task.
    lost_refresh: VecDeque<(EntryId, RefreshGeneration)>,
    reads: ReadCounts,
    subscribers: usize,
    entries: HashMap<QueryKey, EntryCore>,
    defaults: QueryOptions,
    next_sub_id: SubscriptionId,
    /// Incarnation counter for newly created entries.
    next_incarnation: Incarnation,
    cancellation_policy: CancellationPolicy,
}

impl Inner {
    #[cfg(test)]
    fn new(defaults: QueryOptions) -> Self {
        Self::configured(defaults, CancellationPolicy::KeepRunning, None)
    }

    pub(crate) fn configured(
        defaults: QueryOptions,
        cancellation_policy: CancellationPolicy,
        max_idle_entries: Option<usize>,
    ) -> Self {
        Self {
            idle: IdleQueue::new(max_idle_entries),
            lost_refresh: VecDeque::new(),
            reads: ReadCounts::default(),
            subscribers: 0,
            entries: HashMap::new(),
            defaults,
            next_sub_id: SubscriptionId::default(),
            next_incarnation: Incarnation::default(),
            cancellation_policy,
        }
    }

    pub(crate) fn stats(&self) -> crate::CacheStats {
        crate::CacheStats {
            entries: self.entries.len(),
            idle_entries: self.idle.len,
            inflight: self.reads.inflight,
            subscribers: self.subscribers,
            deduplicated: self.reads.deduplicated,
            evictions: self.idle.evictions,
            expirations: self.idle.expirations,
        }
    }

    /// No creation, registration, GC touch or other effects.
    pub(crate) fn peek(&self, key: &QueryKey) -> Option<Snapshot> {
        self.entries.get(key).map(EntryCore::snapshot_now)
    }

    /// Every command runs once under the lock. All commands share the same
    /// lifecycle rules and publish their merged snapshots last.
    pub(crate) fn handle<C: Command>(
        &mut self,
        command: C,
        now: Instant,
    ) -> HandleOutput<C::Output> {
        let mut ctx = Transition::new(now, self.reads);
        let outcome = command.apply(self, &mut ctx);
        self.post_rules(&mut ctx);
        self.reads = ctx.reads;
        self.flush_notifies(&mut ctx);
        HandleOutput {
            outcome,
            effects: ctx.effects,
            retired: ctx.retired,
        }
    }

    /// Fetch-or-create with a fresh incarnation on insert.
    fn entry_or_create(&mut self, key: &QueryKey) -> (&mut EntryCore, &mut IdleQueue) {
        let entry = self.entries.entry(key.clone()).or_insert_with(|| {
            EntryCore::new(
                key,
                self.next_incarnation.advance(),
                self.cancellation_policy,
            )
        });
        (entry, &mut self.idle)
    }

    fn current_entry(&mut self, id: &EntryId) -> Option<&mut EntryCore> {
        self.entries
            .get_mut(&id.key)
            .filter(|e| e.incarnation == id.incarnation)
    }

    /// Append one merged `Notify` per marked key, after every
    /// `StartFetch` in the batch.
    fn flush_notifies(&mut self, ctx: &mut Transition) {
        for key in std::mem::take(&mut ctx.notify) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            e.notify(ctx);
        }
    }

    /// Test hook: force-remove an entry, simulating a completed GC.
    #[cfg(test)]
    pub(crate) fn remove_entry_for_test(
        &mut self,
        key: &QueryKey,
    ) -> Option<tokio::sync::oneshot::Sender<()>> {
        match self.entries.remove(key)?.activity {
            Activity::Fetching(flight) => flight.signal,
            _ => None,
        }
    }
}
