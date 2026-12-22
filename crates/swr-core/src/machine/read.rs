//! Read policies, consumer registration, and in-flight request arbitration.

use std::time::Duration;

use super::activity::Intent;
use super::{
    Activity, EntryCore, Flight, Inner, ReadOutcome, Registration, Subscription, SubscriptionId,
    Transition, WaiterToken,
};
use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue};
use crate::{CancellationPolicy, QueryKey, ReadPolicy, RevalidateOutcome, Snapshot};

impl EntryCore {
    fn register(
        &mut self,
        fetcher: Option<ErasedFetcher>,
        compare: Option<ErasedCompare>,
        ctx: &mut Transition,
    ) {
        if let Some(fetcher) = fetcher {
            ctx.retired.fetcher = self.fetcher.replace(fetcher);
        }
        if let Some(compare) = compare {
            ctx.retired.compare = self.compare.replace(compare);
        }
    }

    /// Unlike a waiter poke, an explicit refresh survives the write gate.
    pub(super) fn revalidate(&mut self, key: &QueryKey, ctx: &mut Transition) -> RevalidateOutcome {
        if self.fetcher.is_none() {
            return RevalidateOutcome::NoFetcher;
        }
        ctx.mark_touched(key);
        let intent = if self.is_active() {
            Intent::Consumer
        } else {
            Intent::Background
        };
        if let Activity::Mutating(batch) = &mut self.activity {
            batch.defer_manual(intent);
            return RevalidateOutcome::Deferred;
        }
        if self.start_fetch(key, intent, ctx).is_some() {
            RevalidateOutcome::Started
        } else {
            RevalidateOutcome::AlreadyInFlight
        }
    }

    /// A subscription or an immediate stale hit has no waiter to retry it.
    /// Seeing an overlay alone does not make the underlying value stale.
    fn refresh_stale(
        &mut self,
        key: &QueryKey,
        stale_time: Duration,
        intent: Intent,
        ctx: &mut Transition,
    ) {
        if self.is_mutating() && !self.committed_stale(stale_time, ctx.now) {
            return;
        }
        if let Activity::Mutating(batch) = &mut self.activity {
            if self.fetcher.is_some() {
                batch.defer_read(intent);
            }
        } else {
            self.start_fetch(key, intent, ctx);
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
            self.start_fetch(key, Intent::Consumer, ctx);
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
                ctx.retired.fetcher = fetcher;
                ctx.retired.compare = compare;
                return ReadOutcome::Ready(Snapshot::empty());
            };
            // A cache read must not redirect an existing subscription's I/O.
            if e.fetcher.is_none() {
                e.register(fetcher, compare, ctx);
            } else {
                ctx.retired.fetcher = fetcher;
                ctx.retired.compare = compare;
            }
            e.opts.last_touch_gc_time = Some(opts.gc_time);
            ctx.mark_touched(&key);
            return ReadOutcome::Ready(e.snapshot_now());
        }
        let e = self.entry_or_create(&key);
        e.register(fetcher, compare, ctx);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        ctx.mark_touched(&key);

        // An overlay is an SWR hit, never a fresh hit.
        let stale = e.is_stale(opts.stale_time, ctx.now);
        if e.content.displayed().is_some() && (!stale || policy == ReadPolicy::StaleWhileRevalidate)
        {
            if stale {
                // A fresh hit has no refresh demand and must not adopt a poll.
                e.refresh_stale(&key, opts.stale_time, Intent::Background, ctx);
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
        e.register(fetcher, compare, ctx);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        let stale_time = opts.stale_time;
        e.opts.subs.insert(sub_id, opts);
        e.gc_gen.advance();
        ctx.mark_refresh_changed(&key);
        if e.is_stale(stale_time, ctx.now) {
            e.refresh_stale(&key, stale_time, Intent::Consumer, ctx);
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
        let Some(e) = self
            .current_entry(&flight.entry)
            .filter(|e| e.inflight() == Some(flight.seq))
        else {
            let (Ok(value) | Err(value)) = result;
            ctx.retired.values.push(value);
            return;
        };
        // Starting a request does not make an invalidated value fresh.
        let still_invalid = result.is_err() && e.is_invalidated();
        match result {
            Ok(value) => e.content.commit(value, flight.seq, ctx, e.compare.as_ref()),
            Err(error) => e.content.fail_fetch(error, flight.seq, ctx),
        }
        e.replace_activity(
            if still_invalid {
                Activity::Invalidated
            } else {
                Activity::Idle
            },
            ctx,
        );
        let key = &flight.entry.key;
        ctx.mark_touched(key);
        ctx.mark_notify(key);
        ctx.mark_refresh_changed(key);
    }
}
