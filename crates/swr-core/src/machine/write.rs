//! Write arbitration and invalidation. The entry always owns the committed
//! value; the optimistic overlay is for display only, never a rollback source.

use std::any::TypeId;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;

use super::activity::Intent;
use super::{Activity, Content, EntryCore, EntryId, Inner, Sequence, Transition};
use crate::erased::ErasedValue;
use crate::{CacheWrite, QueryKey, Segment};

/// Every begin takes a ticket, including writes without an optimistic value.
#[derive(Debug)]
pub(crate) struct MutationToken {
    entry: EntryId,
    pub(super) seq: Sequence,
}

pub(crate) enum MutationResult {
    Write(CacheWrite<ErasedValue>),
    /// Legacy `Ok(None)` or `populate: false`: keep displaying the overlay
    /// until a fetch or a later write replaces it, without declaring it fresh.
    KeepDisplayed,
    Failed {
        /// Only the dynamic API can publish a mutation error as a query error.
        error: Option<ErasedValue>,
        rollback: bool,
    },
}

impl MutationResult {
    fn discard(self, ctx: &mut Transition) {
        if let Self::Write(CacheWrite::Replace(value))
        | Self::Failed {
            error: Some(value), ..
        } = self
        {
            ctx.retired.values.push(value);
        }
    }
}

pub(crate) enum Invalidation {
    Exact(QueryKey),
    Family(TypeId),
    Prefix(Vec<Segment>),
}

/// Reject obvious misses without following the key's segment allocation.
/// This tag is never an identity: collisions still require `matches_prefix`.
#[derive(Default, PartialEq, Eq)]
pub(super) struct PrefixHint(u16);

impl PrefixHint {
    pub(super) fn of(first: &Segment) -> Self {
        let mut hash = DefaultHasher::new();
        first.hash(&mut hash);
        Self(hash.finish() as u16)
    }
}

/// Only the last writer to start controls population and its own revalidation
/// policy. Read demand belongs to the whole batch, not to a writer's ticket.
pub(super) struct MutationBatch {
    pub(super) active: NonZeroUsize,
    revalidate: bool,
    invalidation: Option<Mark>,
    /// An authoritative write can satisfy an interrupted or blocked read.
    read: Option<Intent>,
    /// An explicit refresh requested during the batch must still run.
    manual: Option<Intent>,
}

/// Relative to the latest writer. Population clears a prior invalidation,
/// but must preserve one received while the write was running.
#[derive(PartialEq, Eq)]
enum Mark {
    BeforeWrite,
    DuringWrite,
}

impl MutationBatch {
    fn begin(entry: &EntryCore) -> Self {
        let (active, read, manual) = match &entry.activity {
            Activity::Mutating(batch) => (
                batch
                    .active
                    .checked_add(1)
                    .expect("too many live mutations"),
                batch.read,
                batch.manual,
            ),
            Activity::Fetching(flight) => (NonZeroUsize::MIN, Some(flight.intent), None),
            Activity::Idle | Activity::Invalidated => (NonZeroUsize::MIN, None, None),
        };
        Self {
            active,
            revalidate: false,
            invalidation: entry.is_invalidated().then_some(Mark::BeforeWrite),
            read,
            manual,
        }
    }

    pub(super) fn defer_read(&mut self, intent: Intent) {
        self.read = self.read.max(Some(intent));
    }

    pub(super) fn defer_manual(&mut self, intent: Intent) {
        self.manual = self.manual.max(Some(intent));
    }

    /// Waiters can retry on notification. Do not resurrect a subscriber's
    /// read after unmount, or downgrade a coalesced background request.
    fn next_read(&self, subscribed: bool) -> Option<Intent> {
        let requested = self.revalidate || self.manual.is_some();
        let demand = self.read.max(self.manual);
        if demand == Some(Intent::Background) || (requested && !subscribed) {
            Some(Intent::Background)
        } else if subscribed && (requested || demand.is_some() || self.invalidation.is_some()) {
            Some(Intent::Consumer)
        } else {
            None
        }
    }

    fn apply(
        &mut self,
        result: MutationResult,
        content: &mut Content,
        seq: &mut Sequence,
        ctx: &mut Transition,
    ) {
        match result {
            MutationResult::Write(CacheWrite::Replace(value)) => {
                // A replacement older than the invalidation cannot satisfy
                // a stale reader, even when there are no subscribers left.
                if self.invalidation != Some(Mark::DuringWrite) {
                    self.read = None;
                    self.invalidation = None;
                }
                content.commit(value, seq.advance(), ctx, false);
            }
            MutationResult::Write(CacheWrite::KeepCommitted) => content.set_overlay(None, ctx),
            MutationResult::Write(CacheWrite::Invalidate) => {
                content.set_overlay(None, ctx);
                self.invalidation = Some(Mark::DuringWrite);
            }
            MutationResult::KeepDisplayed => {}
            MutationResult::Failed { error, rollback } => {
                if rollback && content.optimistic.is_some() {
                    // Data, its timestamp, and the preceding error never moved.
                    content.set_overlay(None, ctx);
                    ctx.retired.values.extend(error);
                } else if let Some(error) = error {
                    content.fail_mutation(error, ctx);
                }
            }
        }
    }
}

impl EntryCore {
    pub(super) fn is_invalidated(&self) -> bool {
        match &self.activity {
            Activity::Invalidated => true,
            Activity::Mutating(batch) => batch.invalidation.is_some(),
            Activity::Fetching(flight) => flight.invalidated,
            Activity::Idle => false,
        }
    }

    fn invalidate(&mut self, key: &QueryKey, ctx: &mut Transition) {
        // A stale mark is not an access. Preserve the original idle deadline,
        // but still schedule GC if invalidation retires a background flight.
        if self.is_quiescent() {
            // No observer can see this internal stale flag. A detached waiter
            // may still be listening for a commit, so keep its notification.
            if self.tx.receiver_count() == 0 {
                self.activity = Activity::Invalidated;
                return;
            }
        } else {
            ctx.mark_touched(key);
        }
        ctx.mark_notify(key);
        if let Activity::Mutating(batch) = &mut self.activity {
            batch.invalidation = Some(Mark::DuringWrite);
            return;
        }
        if self.inflight().is_some() {
            self.seq.advance();
        }
        self.replace_activity(Activity::Invalidated, ctx);
        if self.is_active() {
            self.start_fetch(key, Intent::Consumer, ctx);
        }
    }
}

impl Inner {
    pub(super) fn on_mutate_set(
        &mut self,
        key: &QueryKey,
        value: ErasedValue,
        ctx: &mut Transition,
    ) {
        let default_gc = self.defaults.gc_time;
        let (e, idle) = self.entry_or_create(key);
        // A local set satisfies earlier reads and revokes writer decisions,
        // but neither opens the gate nor cancels an explicit refresh.
        if let Activity::Mutating(batch) = &mut e.activity {
            batch.invalidation = None;
            batch.revalidate = false;
            batch.read = None;
        } else {
            e.replace_activity(Activity::Idle, ctx);
        }
        e.content.commit(value, e.seq.advance(), ctx, false);
        // No further entry changes or fetches on this path. Keep the watch
        // snapshot current even without listeners, but defer to eviction when
        // a capacity limit could remove the entry in this same transition.
        e.after_touch(key, default_gc, idle, ctx);
        if idle.bounded() {
            ctx.mark_notify(key);
        } else {
            e.notify(ctx);
        }
    }

    pub(super) fn on_mutate_begin(
        &mut self,
        key: QueryKey,
        optimistic: Option<ErasedValue>,
        ctx: &mut Transition,
    ) -> MutationToken {
        let (e, _) = self.entry_or_create(&key);
        let batch = MutationBatch::begin(e);
        e.replace_activity(Activity::Mutating(batch), ctx);
        e.content.set_overlay(optimistic, ctx);
        ctx.mark_touched(&key);
        ctx.mark_notify(&key);
        MutationToken {
            entry: EntryId {
                key,
                incarnation: e.incarnation,
            },
            seq: e.seq.advance(),
        }
    }

    pub(super) fn on_mutate_end(
        &mut self,
        token: MutationToken,
        result: MutationResult,
        revalidate: bool,
        ctx: &mut Transition,
    ) {
        let MutationToken { entry, seq } = token;
        let Some(e) = self.current_entry(&entry) else {
            result.discard(ctx);
            return;
        };
        let subscribed = e.is_active();
        let Activity::Mutating(batch) = &mut e.activity else {
            result.discard(ctx);
            return;
        };
        if seq == e.seq {
            batch.apply(result, &mut e.content, &mut e.seq, ctx);
            batch.revalidate = revalidate;
        } else {
            result.discard(ctx);
        }
        // A superseded future can release the gate, but cannot replace the
        // winner's decision or undo an intervening invalidation.
        if let Some(remaining) = NonZeroUsize::new(batch.active.get() - 1) {
            batch.active = remaining;
        } else {
            let next = batch.next_read(subscribed);
            e.activity = if batch.invalidation.is_some() {
                Activity::Invalidated
            } else {
                Activity::Idle
            };
            if let Some(intent) = next {
                e.start_fetch(&entry.key, intent, ctx);
            }
        }
        ctx.mark_touched(&entry.key);
        ctx.mark_notify(&entry.key);
    }

    pub(super) fn on_invalidate(&mut self, scope: Invalidation, ctx: &mut Transition) {
        match scope {
            Invalidation::Exact(key) => {
                if let Some(entry) = self.entries.get_mut(&key) {
                    entry.invalidate(&key, ctx);
                }
            }
            Invalidation::Family(id) => self.invalidate_matching(|key, _| key.belongs_to(id), ctx),
            Invalidation::Prefix(prefix) => {
                let hint = prefix.first().map(PrefixHint::of);
                self.invalidate_matching(
                    |key, entry| {
                        hint.as_ref().is_none_or(|tag| {
                            *tag == entry.prefix_hint && key.matches_prefix(&prefix)
                        })
                    },
                    ctx,
                );
            }
        }
    }

    fn invalidate_matching(
        &mut self,
        matches: impl Fn(&QueryKey, &EntryCore) -> bool,
        ctx: &mut Transition,
    ) {
        for (key, entry) in &mut self.entries {
            if matches(key, entry) {
                entry.invalidate(key, ctx);
            }
        }
    }
}
