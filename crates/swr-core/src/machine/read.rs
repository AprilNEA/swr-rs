//! Read policies, consumer registration, and in-flight request arbitration.

use tokio::sync::oneshot;

use super::{Effect, EntryCore, Flight, Inner, Outcome, ReadOutcome, Registration, Transition};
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

    /// Consume a seq, mark it in flight, emit `StartFetch`.
    ///
    /// Also clears `invalidated_at`: the started fetch is the one converging the
    /// invalidation, and its own commit must find the flag already cleared (the
    /// mutation-closing revalidation makes the same move).
    pub(super) fn start_fetch(&mut self, key: &QueryKey, ctx: &mut Transition) -> u64 {
        debug_assert!(self.can_start_fetch(), "start_fetch precondition violated");
        self.seq += 1;
        self.inflight = Some(self.seq);
        self.invalidated_at = None;
        self.background_intent = !self.is_active() && self.waiters == 0;
        let cancel = if self.cancellation_policy == CancellationPolicy::CancelWhenUnused {
            let (tx, rx) = oneshot::channel();
            self.cancel = Some(tx);
            Some(rx)
        } else {
            None
        };
        let fetcher = self
            .fetcher
            .clone()
            .expect("start_fetch precondition: fetcher present");
        ctx.effects.push(Effect::StartFetch {
            flight: Flight {
                key: key.clone(),
                incarnation: self.incarnation,
                seq: self.seq,
            },
            fetcher,
            cancel,
        });
        self.seq
    }
}

impl Inner {
    /// The read path: cache-only, stale-while-revalidate, or ensure-fresh.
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
            // A missing entry is *not* created.
            let Some(e) = self.entries.get_mut(&key) else {
                return ReadOutcome::Ready(Snapshot::empty());
            };
            // Preserve first registration on an observer-only entry, but a
            // cache read must not redirect an existing subscription's I/O.
            if e.fetcher.is_none() {
                e.register(fetcher, compare);
            }
            e.opts.last_touch_gc_time = Some(opts.gc_time);
            ctx.mark_touched(&key);
            return ReadOutcome::Ready(e.snapshot_now());
        }

        // Create if missing; fetcher last-wins; record read opts.
        let e = self.entry_or_create(&key);
        e.register(fetcher, compare);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        ctx.mark_touched(&key);

        // A displayed overlay is an SWR hit, never a fresh hit. Both a
        // missing value and a stale EnsureFresh read take the same wait path.
        let stale = e.is_stale(opts.stale_time, ctx.now);
        if e.displayed().is_some() && (!stale || policy == ReadPolicy::StaleWhileRevalidate) {
            if stale && e.can_start_fetch() {
                e.start_fetch(&key, ctx);
                ctx.mark_notify(&key);
            }
            if policy == ReadPolicy::StaleWhileRevalidate && e.inflight.is_some() {
                // Returning stale data immediately is explicit background intent,
                // including when this read joins a subscriber-owned flight.
                e.background_intent = true;
            }
            return ReadOutcome::Ready(e.snapshot_now());
        }
        let incarnation = if e.cancellation_policy == CancellationPolicy::CancelWhenUnused {
            e.waiters += 1;
            e.gc_gen += 1;
            Some(e.incarnation)
        } else {
            None
        };
        let target = if let Some(seq) = e.inflight {
            seq
        } else if e.can_start_fetch() {
            ctx.mark_notify(&key);
            e.start_fetch(&key, ctx)
        } else if e.mutation_active > 0 {
            // A previous writer may already have populated data at e.seq
            // while a superseded mutation still holds the flight gate. That
            // stale data must not immediately satisfy this new wait.
            e.seq + 1
        } else {
            if incarnation.is_some() {
                e.waiters -= 1;
            }
            return ReadOutcome::NoFetcher;
        };
        ReadOutcome::Wait {
            target,
            incarnation,
            rx: e.tx.subscribe(),
        }
    }

    /// A `QueryHandle` subscription is being created.
    pub(super) fn on_subscribe(&mut self, query: Registration, ctx: &mut Transition) -> Outcome {
        let Registration {
            key,
            fetcher,
            compare,
            opts,
        } = query;
        let sub_id = self.next_sub_id;
        self.next_sub_id += 1;
        let e = self.entry_or_create(&key);
        ctx.mark_touched(&key);
        // Last-wins only when a fetcher is provided.
        e.register(fetcher, compare);
        e.opts.last_touch_gc_time = Some(opts.gc_time);
        let stale = e.is_stale(opts.stale_time, ctx.now);
        e.opts.subs.insert(sub_id, opts);
        // Invalidate any pending GC timer.
        e.gc_gen += 1;
        ctx.mark_refresh_changed(&key);
        // Missing or stale data starts a fetch when possible.
        if (e.data.is_none() || stale) && e.can_start_fetch() {
            e.start_fetch(&key, ctx);
            ctx.mark_notify(&key);
        }
        // No extra Notify for the subscription itself: the watch channel's
        // current value already is the snapshot.
        Outcome::Subscribed {
            sub_id,
            rx: e.tx.subscribe(),
        }
    }

    /// A `QueryHandle` was dropped.
    pub(super) fn on_unsubscribe(&mut self, key: &QueryKey, sub_id: u64, ctx: &mut Transition) {
        // Unknown keys are ignored.
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        if e.opts.subs.remove(&sub_id).is_none() {
            return;
        }
        ctx.mark_touched(key);
        ctx.mark_refresh_changed(key);
        // The GC and refresh post-rules do the rest.
    }

    /// A manual request conveys background intent; a waiter poke does not.
    pub(super) fn on_revalidate_requested(
        &mut self,
        key: &QueryKey,
        source: Revalidation,
        ctx: &mut Transition,
    ) {
        // No entry or no fetcher — nothing to do.
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        if e.fetcher.is_none() {
            return;
        }
        ctx.mark_touched(key);
        if e.can_start_fetch() {
            e.start_fetch(key, ctx);
            ctx.mark_notify(key);
        }
        if source == Revalidation::Manual && !e.is_active() && e.inflight.is_some() {
            e.background_intent = true;
        }
    }

    pub(super) fn on_commit(
        &mut self,
        flight: &Flight,
        result: Result<ErasedValue, ErasedValue>,
        ctx: &mut Transition,
    ) {
        let key = &flight.key;
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        // GC, intervening mutations, and superseding reads fence both outcomes.
        if e.incarnation != flight.incarnation
            || e.mutation_active > 0
            || e.inflight != Some(flight.seq)
        {
            return;
        }
        debug_assert_eq!(e.seq, flight.seq);
        debug_assert!(e.invalidated_at.is_none());
        match result {
            Ok(value) => {
                // Keep equal data by identity, but still advance freshness and wake waiters.
                let unchanged = e
                    .compare
                    .as_ref()
                    .zip(e.data.as_ref())
                    .is_some_and(|(compare, old)| compare(old, &value));
                if !unchanged {
                    e.data = Some(value);
                }
                e.data_seq = flight.seq;
                e.updated_at = Some(ctx.now);
                e.error = None;
                e.error_seq = 0;
                e.optimistic = None;
            }
            Err(error) => {
                // Failed refreshes preserve the last good value and its timestamp.
                e.error = Some(error);
                e.error_seq = flight.seq;
            }
        }
        e.inflight = None;
        e.release_signal(ctx);
        ctx.mark_touched(key);
        ctx.mark_notify(key);
        ctx.mark_refresh_changed(key);
    }
}
