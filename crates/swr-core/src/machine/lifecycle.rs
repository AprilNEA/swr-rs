//! Environment-triggered revalidation, unused reads, and timer generations.

use super::{Effect, Inner, TimerKind, Transition};
use crate::{CancellationPolicy, QueryKey, SwrEvent};

impl Inner {
    /// An environment event broadcast.
    pub(super) fn on_broadcast(&mut self, ev: SwrEvent, ctx: &mut Transition) {
        let now = ctx.now;
        let default_stale = self.defaults.stale_time;
        let default_throttle = self.defaults.focus_throttle;
        for (key, e) in &mut self.entries {
            if !e.is_active() {
                continue;
            }
            let enabled = match ev {
                SwrEvent::Focus => e.opts.any_on_focus(),
                SwrEvent::Online => e.opts.any_on_online(),
            };
            if !enabled {
                continue;
            }
            // focus events are throttled per entry; online
            // events are not (mirrors SWR's focusThrottleInterval).
            if ev == SwrEvent::Focus && e.focus_blocked_until.is_some_and(|until| now < until) {
                continue;
            }
            if !e.is_stale(e.opts.min_stale_time(default_stale), now) {
                continue;
            }
            if !e.can_start_fetch() {
                continue;
            }
            if ev == SwrEvent::Focus {
                // Re-arm the throttle window on each accepted focus event.
                e.focus_blocked_until =
                    now.checked_add(e.opts.min_focus_throttle(default_throttle));
            }
            ctx.mark_touched(key);
            e.start_fetch(key, ctx);
            ctx.mark_notify(key);
        }
    }

    /// A GC timer fired.
    pub(super) fn on_timer_gc(&mut self, key: &QueryKey, generation: u64) {
        // Missing entry or stale generation — ignore.
        let Some(e) = self.entries.get(key) else {
            return;
        };
        if generation != e.gc_gen {
            return;
        }
        // Remove; dropping the watch sender closes every receiver.
        if e.is_quiescent() {
            self.entries.remove(key);
        }
    }

    /// A refresh timer fired.
    pub(super) fn on_timer_refresh(
        &mut self,
        key: &QueryKey,
        generation: u64,
        ctx: &mut Transition,
    ) {
        // Missing entry or stale generation — ignore.
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        if generation != e.refresh_gen {
            return;
        }
        // No subscribers — natural stop.
        if !e.is_active() {
            return;
        }
        // A busy entry or one without a loader only re-arms the timer.
        if e.can_start_fetch() {
            ctx.mark_touched(key);
            e.start_fetch(key, ctx);
            ctx.mark_notify(key);
        }
        ctx.mark_refresh_changed(key);
    }

    /// GC and refresh post-rules, run after every event over the touched
    /// entries.
    pub(super) fn post_rules(&mut self, ctx: &mut Transition) {
        let now = ctx.now;
        let default_gc = self.defaults.gc_time;
        // Quiescent entries (re)start the GC countdown. An in-flight
        // request defers scheduling until its commit lands.
        for key in std::mem::take(&mut ctx.touched) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            if e.cancellation_policy == CancellationPolicy::CancelWhenUnused
                && e.inflight.is_some()
                && !e.background_intent
                && !e.is_active()
                && e.waiters == 0
            {
                e.discard_flight(ctx);
                // The aborted refresh did not establish freshness. Keep stale
                // data and errors untouched; cancellation is not a fetch error.
                e.invalidated_at = Some(e.seq);
                ctx.mark_notify(&key);
            }
            if e.is_quiescent() {
                e.gc_gen += 1;
                // An unrepresentable deadline (huge gc_time) means: never
                // collect — skip scheduling instead of overflowing.
                if let Some(at) = now.checked_add(e.opts.gc_time(default_gc)) {
                    ctx.effects.push(Effect::ScheduleTimer {
                        key,
                        kind: TimerKind::Gc,
                        at,
                        generation: e.gc_gen,
                    });
                }
            }
        }
        // Reschedule when the refresh basis changed.
        for key in ctx.refresh_changed.drain(..) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            if e.is_active() {
                if let Some(at) = e
                    .opts
                    .refresh_interval()
                    .and_then(|interval| now.checked_add(interval))
                {
                    e.refresh_gen += 1;
                    ctx.effects.push(Effect::ScheduleTimer {
                        key,
                        kind: TimerKind::Refresh,
                        at,
                        generation: e.refresh_gen,
                    });
                }
            } else {
                // Natural expiry: no reschedule, just invalidate old timers.
                e.refresh_gen += 1;
            }
        }
    }
}
