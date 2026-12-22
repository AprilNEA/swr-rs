//! Flight settlement. An equality check is only a hint about Arc identity;
//! it never grants permission to commit a response.

use std::sync::Arc;

use super::{Activity, Command, EntryCore, Flight, Inner, Transition};
use crate::erased::{ErasedCompare, ErasedValue};

pub(crate) struct Comparison {
    old: ErasedValue,
    compare: ErasedCompare,
}

impl Comparison {
    /// Run only in the executor, with neither the cache nor the watch locked.
    pub(crate) fn equal(&self, candidate: &ErasedValue) -> bool {
        (self.compare)(&self.old, candidate)
    }

    fn still_applies(&self, entry: &EntryCore) -> bool {
        entry
            .content
            .data()
            .is_some_and(|old| Arc::ptr_eq(old, &self.old))
            && entry
                .compare
                .as_ref()
                .is_some_and(|cmp| Arc::ptr_eq(cmp, &self.compare))
    }
}

impl Inner {
    fn accepting(&mut self, flight: &Flight) -> Option<&mut EntryCore> {
        self.current_entry(&flight.entry)
            .filter(|e| e.inflight() == Some(flight.seq))
    }

    pub(crate) fn comparison(&mut self, flight: &Flight) -> Option<Comparison> {
        let entry = self.accepting(flight)?;
        Some(Comparison {
            compare: entry.compare.clone()?,
            old: entry.content.data()?.clone(),
        })
    }
}

pub(crate) struct Commit<'a> {
    pub flight: &'a Flight,
    pub result: Result<ErasedValue, ErasedValue>,
    pub equal: Option<&'a Comparison>,
}

impl Command for Commit<'_> {
    type Output = ();

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) {
        let Some(entry) = inner.accepting(self.flight) else {
            let (Ok(value) | Err(value)) = self.result;
            ctx.retired.values.push(value);
            return;
        };
        let seq = self.flight.seq;
        // A failed request cannot clear an explicit invalidation.
        let still_invalid = self.result.is_err() && entry.is_invalidated();
        match self.result {
            Ok(value) => {
                let reuse = self.equal.is_some_and(|cmp| cmp.still_applies(entry));
                entry.content.commit(value, seq, ctx, reuse);
            }
            Err(error) => entry.content.fail_fetch(error, seq, ctx),
        }
        let next = if still_invalid {
            Activity::Invalidated
        } else {
            Activity::Idle
        };
        entry.replace_activity(next, ctx);
        let key = &self.flight.entry.key;
        ctx.mark_touched(key);
        ctx.mark_notify(key);
        ctx.restart_refresh(key);
    }
}

/// The executor dropped a task before it returned a result. Do not invent a
/// typed loader error, wipe data, or start a retry on a shutting-down executor.
pub(crate) struct Interrupted(pub Flight);

impl Command for Interrupted {
    type Output = ();

    fn apply(self, inner: &mut Inner, ctx: &mut Transition) {
        let Some(entry) = inner.accepting(&self.0) else {
            return;
        };
        entry.interrupted = self.0.seq;
        entry.replace_activity(Activity::Invalidated, ctx);
        ctx.mark_touched(&self.0.entry.key);
        ctx.mark_notify(&self.0.entry.key);
    }
}
