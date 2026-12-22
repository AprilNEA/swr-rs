//! Committed data, the displayed overlay and the latest error are independent.
//! Only committed data carries a timestamp; only fetch failures wake readers.

use super::{EntryCore, Sequence, Transition};
use crate::erased::{ErasedCompare, ErasedValue};
use crate::{Instant, Snapshot};

struct Committed {
    value: ErasedValue,
    seq: Sequence,
    updated_at: Instant,
}

enum Failure {
    Fetch { error: ErasedValue, seq: Sequence },
    Mutation(ErasedValue),
}

#[derive(Default)]
pub(super) struct Content {
    committed: Option<Committed>,
    failure: Option<Failure>,
    pub(super) optimistic: Option<ErasedValue>,
}

impl Content {
    pub(super) fn data(&self) -> Option<&ErasedValue> {
        self.committed.as_ref().map(|data| &data.value)
    }

    pub(super) fn displayed(&self) -> Option<&ErasedValue> {
        self.optimistic.as_ref().or_else(|| self.data())
    }

    pub(super) fn updated_at(&self) -> Option<Instant> {
        self.committed.as_ref().map(|data| data.updated_at)
    }

    /// Only fetches opt into structural sharing. Even an equal value must
    /// advance the committed sequence and timestamp to release waiting reads.
    pub(super) fn commit(
        &mut self,
        value: ErasedValue,
        seq: Sequence,
        ctx: &mut Transition,
        compare: Option<&ErasedCompare>,
    ) {
        let mut value = value;
        if let Some(old) = &mut self.committed {
            if !compare.is_some_and(|equal| equal(&old.value, &value)) {
                std::mem::swap(&mut old.value, &mut value);
            }
            old.seq = seq;
            old.updated_at = ctx.now;
            ctx.retired.values.push(value);
        } else {
            self.committed = Some(Committed {
                value,
                seq,
                updated_at: ctx.now,
            });
        }
        self.set_overlay(None, ctx);
        self.set_failure(None, ctx);
    }

    pub(super) fn set_overlay(&mut self, next: Option<ErasedValue>, ctx: &mut Transition) {
        ctx.retired
            .values
            .extend(std::mem::replace(&mut self.optimistic, next));
    }

    fn set_failure(&mut self, next: Option<Failure>, ctx: &mut Transition) {
        if let Some(Failure::Fetch { error, .. } | Failure::Mutation(error)) =
            std::mem::replace(&mut self.failure, next)
        {
            ctx.retired.values.push(error);
        }
    }

    pub(super) fn fail_fetch(&mut self, error: ErasedValue, seq: Sequence, ctx: &mut Transition) {
        self.set_failure(Some(Failure::Fetch { error, seq }), ctx);
    }

    pub(super) fn fail_mutation(&mut self, error: ErasedValue, ctx: &mut Transition) {
        self.set_failure(Some(Failure::Mutation(error)), ctx);
    }
}

impl EntryCore {
    /// The public erased snapshot retains its numeric wire format. An absent
    /// value or non-fetch error has no sequence that can satisfy a waiter.
    pub(super) fn snapshot_now(&self) -> Snapshot {
        let (error, error_seq) = match &self.content.failure {
            Some(Failure::Fetch { error, seq }) => (Some(error.clone()), seq.get()),
            Some(Failure::Mutation(error)) => (Some(error.clone()), 0),
            None => (None, 0),
        };
        Snapshot {
            data: self.content.displayed().cloned(),
            is_optimistic: self.content.optimistic.is_some(),
            invalidated: self.is_invalidated(),
            error,
            data_seq: self
                .content
                .committed
                .as_ref()
                .map_or(0, |data| data.seq.get()),
            error_seq,
            inflight: self.inflight().map(Sequence::get),
            is_mutating: self.is_mutating(),
            updated_at: self.content.updated_at(),
            version: self.snap_version,
        }
    }
}
