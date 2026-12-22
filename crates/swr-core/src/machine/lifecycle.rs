//! Environment-triggered revalidation, unused reads, and timer generations.

use super::activity::Intent;
use super::{Effect, Inner, TimerKind, TimerToken, Transition};
use crate::SwrEvent;

impl Inner {
    pub(super) fn on_broadcast(&mut self, ev: SwrEvent, ctx: &mut Transition) {
        let now = ctx.now;
        let default_stale = self.defaults.stale_time;
        let default_throttle = self.defaults.focus_throttle;
        for (key, e) in &mut self.entries {
            let enabled = match ev {
                SwrEvent::Focus => e.opts.any_on_focus(),
                SwrEvent::Online => e.opts.any_on_online(),
            };
            if !enabled {
                continue;
            }
            // Focus events are throttled per entry; online events are not.
            if ev == SwrEvent::Focus && e.focus_blocked_until.is_some_and(|until| now < until) {
                continue;
            }
            if !e.is_stale(e.opts.min_stale_time(default_stale), now)
                || e.start_fetch(key, Intent::Consumer, ctx).is_none()
            {
                continue;
            }
            if ev == SwrEvent::Focus {
                e.focus_blocked_until =
                    now.checked_add(e.opts.min_focus_throttle(default_throttle));
            }
            ctx.mark_touched(key);
        }
    }

    pub(super) fn on_timer(&mut self, token: &TimerToken, ctx: &mut Transition) {
        let Some(e) = self.current_entry(&token.entry) else {
            return;
        };
        let key = &token.entry.key;
        match token.kind {
            TimerKind::Gc(generation) => {
                if generation == e.gc_gen && e.is_quiescent() {
                    self.entries.remove(key);
                }
            }
            TimerKind::Refresh(generation) => {
                if generation != e.refresh_gen || e.opts.refresh_interval().is_none() {
                    return;
                }
                // A busy entry or one without a loader only re-arms the timer.
                if e.start_fetch(key, Intent::Consumer, ctx).is_some() {
                    ctx.mark_touched(key);
                }
                ctx.mark_refresh_changed(key);
            }
        }
    }

    /// Apply cancellation first: it can make an entry eligible for GC.
    pub(super) fn post_rules(&mut self, ctx: &mut Transition) {
        let now = ctx.now;
        let default_gc = self.defaults.gc_time;
        for key in std::mem::take(&mut ctx.touched) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            if e.cancel_unused(ctx) {
                ctx.mark_notify(&key);
            }
            if e.is_quiescent() {
                let kind = TimerKind::Gc(e.gc_gen.advance());
                // An unrepresentable deadline means never collect.
                if let Some(at) = now.checked_add(e.opts.gc_time(default_gc)) {
                    ctx.effects.push(Effect::ScheduleTimer {
                        token: TimerToken {
                            entry: e.id(&key),
                            kind,
                        },
                        at,
                    });
                }
            }
        }
        for key in ctx.refresh_changed.drain(..) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            // Invalidate the old schedule even if the last polling subscriber
            // left other observers behind, or the new deadline overflows.
            let kind = TimerKind::Refresh(e.refresh_gen.advance());
            if let Some(at) = e.opts.refresh_interval().and_then(|d| now.checked_add(d)) {
                ctx.effects.push(Effect::ScheduleTimer {
                    token: TimerToken {
                        entry: e.id(&key),
                        kind,
                    },
                    at,
                });
            }
        }
    }
}
