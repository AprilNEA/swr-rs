//! Write arbitration and invalidation. The entry always owns the committed
//! value; the optimistic overlay is for display only, never a rollback source.

use std::any::TypeId;
use std::num::NonZeroUsize;

use super::{Activity, Content, EntryCore, EntryId, Inner, Sequence, Transition};
use crate::erased::ErasedValue;
use crate::{CacheWrite, Instant, QueryKey, Segment};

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

pub(crate) enum Invalidation {
    Exact(QueryKey),
    Family(TypeId),
    Prefix(Vec<Segment>),
}

/// Only the last writer to start may populate or request a refresh. Earlier
/// writers still count towards the gate until their tickets are consumed.
pub(super) struct MutationBatch {
    pub(super) active: NonZeroUsize,
    revalidate: bool,
    invalidation: Option<Mark>,
}

/// Relative to the latest writer. Population clears a prior invalidation,
/// but must preserve one received while the write was running.
#[derive(PartialEq, Eq)]
enum Mark {
    BeforeWrite,
    DuringWrite,
}

impl MutationBatch {
    fn apply(
        &mut self,
        result: MutationResult,
        content: &mut Content,
        seq: &mut Sequence,
        now: Instant,
    ) {
        match result {
            MutationResult::Write(CacheWrite::Replace(value)) => {
                if self.invalidation == Some(Mark::BeforeWrite) {
                    self.invalidation = None;
                }
                content.commit(value, seq.advance(), now, None);
            }
            MutationResult::Write(CacheWrite::KeepCommitted) => content.optimistic = None,
            MutationResult::Write(CacheWrite::Invalidate) => {
                content.optimistic = None;
                self.invalidation = Some(Mark::DuringWrite);
            }
            MutationResult::KeepDisplayed => {}
            MutationResult::Failed { error, rollback } => {
                if rollback && content.optimistic.is_some() {
                    // Data, its timestamp, and the preceding error never moved.
                    content.optimistic = None;
                } else if let Some(error) = error {
                    content.fail_mutation(error);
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
            Activity::Idle | Activity::Fetching(_) => false,
        }
    }

    fn invalidate(&mut self, key: &QueryKey, ctx: &mut Transition) {
        ctx.mark_touched(key);
        if let Activity::Mutating(batch) = &mut self.activity {
            batch.invalidation = Some(Mark::DuringWrite);
            return;
        }
        if self.inflight().is_some() {
            self.seq.advance();
        }
        self.replace_activity(Activity::Invalidated, ctx);
        if self.is_active() {
            self.start_fetch(key, ctx);
        }
        ctx.mark_notify(key);
    }
}

impl Inner {
    pub(super) fn on_mutate_set(
        &mut self,
        key: &QueryKey,
        value: ErasedValue,
        ctx: &mut Transition,
    ) {
        let e = self.entry_or_create(key);
        // A local set revokes all tickets and pending decisions, but must not
        // open the gate until every outstanding writer has returned.
        if let Activity::Mutating(batch) = &mut e.activity {
            batch.invalidation = None;
            batch.revalidate = false;
        } else {
            e.replace_activity(Activity::Idle, ctx);
        }
        e.content.commit(value, e.seq.advance(), ctx.now, None);
        ctx.mark_touched(key);
        ctx.mark_notify(key);
    }

    pub(super) fn on_mutate_begin(
        &mut self,
        key: QueryKey,
        optimistic: Option<ErasedValue>,
        ctx: &mut Transition,
    ) -> MutationToken {
        let e = self.entry_or_create(&key);
        let active = match &e.activity {
            Activity::Mutating(batch) => batch
                .active
                .checked_add(1)
                .expect("too many live mutations"),
            _ => NonZeroUsize::MIN,
        };
        let batch = MutationBatch {
            active,
            revalidate: false,
            invalidation: e.is_invalidated().then_some(Mark::BeforeWrite),
        };
        e.replace_activity(Activity::Mutating(batch), ctx);
        e.content.optimistic = optimistic;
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
            return;
        };
        let Activity::Mutating(batch) = &mut e.activity else {
            return;
        };
        if seq == e.seq {
            batch.apply(result, &mut e.content, &mut e.seq, ctx.now);
            batch.revalidate = revalidate;
        }
        // A superseded future can release the gate, but cannot replace the
        // winner's decision or undo an intervening invalidation.
        if let Some(remaining) = NonZeroUsize::new(batch.active.get() - 1) {
            batch.active = remaining;
        } else {
            let requested = batch.revalidate;
            e.activity = if batch.invalidation.is_some() {
                Activity::Invalidated
            } else {
                Activity::Idle
            };
            if requested || (e.is_invalidated() && e.is_active()) {
                e.start_fetch(&entry.key, ctx);
                if requested && !e.is_active() {
                    e.retain_in_background();
                }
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
            Invalidation::Family(id) => self.invalidate_matching(|key| key.belongs_to(id), ctx),
            Invalidation::Prefix(prefix) => {
                self.invalidate_matching(|key| key.matches_prefix(&prefix), ctx);
            }
        }
    }

    fn invalidate_matching(&mut self, matches: impl Fn(&QueryKey) -> bool, ctx: &mut Transition) {
        for (key, entry) in &mut self.entries {
            if matches(key) {
                entry.invalidate(key, ctx);
            }
        }
    }
}
