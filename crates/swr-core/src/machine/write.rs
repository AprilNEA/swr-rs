//! Write arbitration and invalidation. The entry always owns the committed
//! value; the optimistic overlay is for display only, never a rollback source.

use std::any::TypeId;

use super::{Ctx, EntryCore, Inner, Outcome, start_fetch};
use crate::erased::ErasedValue;
use crate::{CacheWrite, Instant, QueryKey, Segment};

/// Every begin takes a ticket, including writes without an optimistic value.
#[derive(Debug)]
pub(crate) struct MutationToken {
    key: QueryKey,
    incarnation: u64,
    pub(super) seq: u64,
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

impl EntryCore {
    fn local_write(&mut self, value: ErasedValue, now: Instant, ctx: &mut Ctx) {
        self.discard_flight(ctx);
        self.optimistic = None;
        self.data = Some(value);
        self.data_seq = self.seq;
        self.updated_at = Some(now);
        self.error = None;
        self.error_seq = 0;
    }

    fn apply_mutation(&mut self, result: MutationResult, now: Instant, ctx: &mut Ctx) {
        match result {
            MutationResult::Write(CacheWrite::Replace(value)) => {
                // Population supersedes old dirtiness, not an invalidation
                // received after this command started.
                if self.invalidated_at != Some(self.seq) {
                    self.invalidated_at = None;
                }
                self.local_write(value, now, ctx);
            }
            MutationResult::Write(CacheWrite::KeepCommitted) => self.optimistic = None,
            MutationResult::Write(CacheWrite::Invalidate) => {
                self.optimistic = None;
                self.invalidated_at = Some(self.seq);
            }
            MutationResult::KeepDisplayed => {}
            MutationResult::Failed { error, rollback } => {
                if rollback && self.optimistic.is_some() {
                    // Data, its timestamp, and the preceding error never moved.
                    self.optimistic = None;
                } else if let Some(error) = error {
                    self.error = Some(error);
                    // Waiting reads must never mistake this for a fetch error.
                    self.error_seq = 0;
                }
            }
        }
    }
}

impl Inner {
    pub(super) fn on_mutate_set(
        &mut self,
        key: QueryKey,
        value: ErasedValue,
        now: Instant,
        ctx: &mut Ctx,
    ) {
        let e = self.entry_or_create(&key);
        e.local_write(value, now, ctx);
        e.invalidated_at = None;
        e.revalidate_after_mutation = false;
        ctx.mark_touched(&key);
        ctx.mark_notify(&key);
    }

    pub(super) fn on_mutate_begin(
        &mut self,
        key: QueryKey,
        optimistic: Option<ErasedValue>,
        ctx: &mut Ctx,
    ) -> Outcome {
        let e = self.entry_or_create(&key);
        e.mutation_active += 1;
        // While any mutation is active no new flight can start. Only a new
        // write can advance this sequence and revoke the ticket.
        e.discard_flight(ctx);
        e.optimistic = optimistic;
        e.revalidate_after_mutation = false;
        ctx.mark_touched(&key);
        ctx.mark_notify(&key);
        Outcome::Mutation(MutationToken {
            key,
            incarnation: e.incarnation,
            seq: e.seq,
        })
    }

    pub(super) fn on_mutate_end(
        &mut self,
        token: MutationToken,
        result: MutationResult,
        revalidate: bool,
        now: Instant,
        ctx: &mut Ctx,
    ) {
        let key = &token.key;
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        if e.incarnation != token.incarnation {
            return;
        }
        // A ticket is owned by exactly one future and consumed exactly once.
        e.mutation_active -= 1;
        if token.seq == e.seq {
            e.apply_mutation(result, now, ctx);
            e.revalidate_after_mutation = revalidate;
        }
        // A superseded future can be the last one out. It releases the gate,
        // but cannot replace the latest writer's decision or undo invalidation.
        if e.mutation_active == 0 {
            let requested = std::mem::take(&mut e.revalidate_after_mutation);
            if (requested || (e.invalidated_at.is_some() && e.is_active())) && e.can_start_fetch() {
                start_fetch(e, key, ctx);
                if requested && !e.is_active() {
                    e.background_intent = true;
                }
            }
        }
        ctx.mark_touched(key);
        ctx.mark_notify(key);
    }

    pub(super) fn on_invalidate(&mut self, scope: Invalidation, ctx: &mut Ctx) {
        match scope {
            Invalidation::Exact(key) => {
                if let Some(entry) = self.entries.get_mut(&key) {
                    invalidate(entry, &key, ctx);
                }
            }
            Invalidation::Family(id) => self.invalidate_matching(|key| key.belongs_to(id), ctx),
            Invalidation::Prefix(prefix) => {
                self.invalidate_matching(|key| key.matches_prefix(&prefix), ctx)
            }
        }
    }

    fn invalidate_matching(&mut self, matches: impl Fn(&QueryKey) -> bool, ctx: &mut Ctx) {
        for (key, entry) in &mut self.entries {
            if matches(key) {
                invalidate(entry, key, ctx);
            }
        }
    }
}

fn invalidate(e: &mut EntryCore, key: &QueryKey, ctx: &mut Ctx) {
    ctx.mark_touched(key);
    e.invalidated_at = Some(e.seq);
    if e.mutation_active > 0 {
        return;
    }
    if e.inflight.is_some() {
        e.discard_flight(ctx);
    }
    if e.is_active() && e.can_start_fetch() {
        start_fetch(e, key, ctx);
    }
    ctx.mark_notify(key);
}
