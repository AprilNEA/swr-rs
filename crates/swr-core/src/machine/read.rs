//! Read policies, consumer registration, and in-flight request arbitration.

use super::{
    Activity, EntryCore, Flight, Inner, ReadOutcome, Registration, Subscription, SubscriptionId,
    Transition, WaiterToken,
};
use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::{CancellationPolicy, QueryKey, ReadPolicy, Snapshot};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Revalidation {
    Manual,
    Waiter,
}

impl EntryCore {
    fn register(&mut self, fetcher: Option<ErasedFetcher>, compare: Option<ErasedCompare>) {
        if fetcher.is_some() {
            self.fetcher = fetcher;
        }
        if compare.is_some() {
            self.compare = compare;
        }
    }

    /// A manual request without subscribers conveys background intent;
    /// a waiting reader asking for another attempt does not.
    pub(super) fn revalidate(
        &mut self,
        key: &QueryKey,
        source: Revalidation,
        ctx: &mut Transition,
    ) {
        if self.fetcher.is_none() {
            return;
        }
        ctx.mark_touched(key);
        self.start_fetch(key, ctx);
        if source == Revalidation::Manual && !self.is_active() {
            self.retain_in_background();
        }
    }

    fn wait_for_result(&mut self, key: &QueryKey, ctx: &mut Transition) -> ReadOutcome {
        if self.fetcher.is_none() && !self.is_mutating() {
            return ReadOutcome::NoFetcher;
        }
        let entry = self.id(key);
        // Register before starting the flight so it belongs to the caller.
        let waiter =
            (self.cancellation_policy == CancellationPolicy::CancelWhenUnused).then(|| {
                self.waiters += 1;
                self.gc_gen.advance();
                WaiterToken(entry.clone())
            });
        let target = if self.is_mutating() {
            // A winner may have already committed at this sequence while an
            // older writer still holds the gate. Wait for a *later* result.
            self.seq.successor()
        } else {
            // Join the current flight or start one at the next sequence.
            self.start_fetch(key, ctx);
            self.seq
        };
        ReadOutcome::Wait {
            target,
            entry,
            waiter,
            rx: self.tx.subscribe(),
        }
    }
}

impl Inner {
    pub(super) fn on_read(
        &mut self,
        query: Registration,
        policy: ReadPolicy,
        ctx: &mut Transition,
    ) -> ReadOutcome {
        let Registration {
            key,
            fetcher,
            compare,
            opts,
        } = query;
        if policy == ReadPolicy::CacheOnly {
            let Some(e) = self.entries.get_mut(&key) else {
                return ReadOutcome::Ready(Snapshot::empty());
            };
            // A cache read must not redirect an existing subscription's I/O.
            if e.fetcher.is_none() {
                e.register(fetcher, compare);
            }
            e.opts.last_touch_gc_time = Some(opts.gc_time);
            ctx.mark_touched(&key);
            return ReadOutcome::Ready(e.snapshot_now());
        }
        let e = self.entry_or_create(&key);
        e.register(fetcher, compare);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        ctx.mark_touched(&key);

        // An overlay is an SWR hit, never a fresh hit.
        let stale = e.is_stale(opts.stale_time, ctx.now);
        if e.content.displayed().is_some() && (!stale || policy == ReadPolicy::StaleWhileRevalidate)
        {
            if stale {
                e.start_fetch(&key, ctx);
            }
            if policy == ReadPolicy::StaleWhileRevalidate {
                // Returning immediately can also promote a subscriber-owned flight.
                e.retain_in_background();
            }
            return ReadOutcome::Ready(e.snapshot_now());
        }
        e.wait_for_result(&key, ctx)
    }

    pub(super) fn on_subscribe(
        &mut self,
        query: Registration,
        ctx: &mut Transition,
    ) -> Subscription {
        let Registration {
            key,
            fetcher,
            compare,
            opts,
        } = query;
        let sub_id = self.next_sub_id.advance();
        let e = self.entry_or_create(&key);
        ctx.mark_touched(&key);
        e.register(fetcher, compare);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        let stale = e.is_stale(opts.stale_time, ctx.now);
        e.opts.subs.insert(sub_id, opts);
        e.gc_gen.advance();
        ctx.mark_refresh_changed(&key);
        if stale {
            e.start_fetch(&key, ctx);
        }
        Subscription {
            sub_id,
            rx: e.tx.subscribe(),
        }
    }

    pub(super) fn on_unsubscribe(
        &mut self,
        key: &QueryKey,
        sub_id: SubscriptionId,
        ctx: &mut Transition,
    ) {
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        if e.opts.subs.remove(&sub_id).is_none() {
            return;
        }
        ctx.mark_touched(key);
        ctx.mark_refresh_changed(key);
    }

    pub(super) fn on_commit(
        &mut self,
        flight: &Flight,
        result: Result<ErasedValue, ErasedValue>,
        ctx: &mut Transition,
    ) {
        let Some(e) = self.current_entry(&flight.entry) else {
            return;
        };
        if e.inflight() != Some(flight.seq) {
            return;
        }
        match result {
            Ok(value) => e
                .content
                .commit(value, flight.seq, ctx.now, e.compare.as_ref()),
            Err(error) => e.content.fail_fetch(error, flight.seq),
        }
        e.replace_activity(Activity::Idle, ctx);
        let key = &flight.entry.key;
        ctx.mark_touched(key);
        ctx.mark_notify(key);
        ctx.mark_refresh_changed(key);
    }
}
