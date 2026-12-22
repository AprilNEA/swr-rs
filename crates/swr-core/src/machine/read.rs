//! Read policies, consumer registration, and in-flight request arbitration.

use std::time::Duration;

use super::activity::Intent;
use super::{
    Activity, EntryCore, Inner, ReadOutcome, Registration, Subscription, SubscriptionId,
    Transition, WaiterToken,
};
use crate::erased::{ErasedCompare, ErasedFetcher};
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

    fn wait_for_result(
        &mut self,
        key: &QueryKey,
        bounded: bool,
        ctx: &mut Transition,
    ) -> ReadOutcome {
        if self.fetcher.is_none() && !self.is_mutating() {
            return ReadOutcome::NoFetcher;
        }
        let entry = self.id(key);
        // A capacity eviction could otherwise race the unpolled result, even
        // with KeepRunning. The registration does not change transport policy.
        let waiter = (bounded || self.cancellation_policy == CancellationPolicy::CancelWhenUnused)
            .then(|| {
                self.waiters += 1;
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
            // No more state changes on this path. Apply the normal post-rule
            // in place instead of allocating a key list and looking it up again.
            e.after_touch(&key, self.defaults.gc_time, &mut self.idle, ctx);
            return ReadOutcome::Ready(e.snapshot_now());
        }
        let bounded = self.idle.bounded();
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
        e.wait_for_result(&key, bounded, ctx)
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
        self.subscribers += 1;
        let e = self.entry_or_create(&key);
        ctx.mark_touched(&key);
        e.register(fetcher, compare, ctx);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        let stale_time = opts.stale_time;
        e.opts.subscribe(sub_id, opts);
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
        if !e.opts.unsubscribe(sub_id) {
            return;
        }
        self.subscribers -= 1;
        ctx.mark_touched(key);
        ctx.mark_refresh_changed(key);
    }
}
