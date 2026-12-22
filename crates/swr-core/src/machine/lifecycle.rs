//! Environment-triggered revalidation, unused reads, and timer generations.

use tokio::sync::oneshot;

use super::activity::Intent;
use super::{Effect, EntryCore, Inner, TimerKind, TimerToken, Transition};
use crate::{Instant, QueryKey, SwrEvent};

/// A cache hit can extend the lifetime without spawning another sleeper.
/// Only an earlier deadline needs to replace the pending wake-up.
pub(super) struct GcTimer {
    wake_at: Instant,
    deadline: Instant,
    signal: oneshot::Sender<()>,
}

impl EntryCore {
    fn schedule(
        &self,
        key: &QueryKey,
        kind: TimerKind,
        at: Instant,
        ctx: &mut Transition,
    ) -> oneshot::Sender<()> {
        let (signal, cancel) = oneshot::channel();
        ctx.effects.push(Effect::ScheduleTimer {
            token: TimerToken {
                entry: self.id(key),
                kind,
            },
            at,
            cancel,
        });
        signal
    }

    fn set_gc(&mut self, key: &QueryKey, deadline: Option<Instant>, ctx: &mut Transition) {
        if let (Some(timer), Some(at)) = (&mut self.gc, deadline) {
            if timer.wake_at <= at {
                timer.deadline = at;
                return;
            }
        }
        if let Some(timer) = self.gc.take() {
            ctx.effects.push(Effect::ReleaseSignal(timer.signal));
        }
        if let Some(at) = deadline {
            let kind = TimerKind::Gc(self.gc_gen.advance());
            self.gc = Some(GcTimer {
                wake_at: at,
                deadline: at,
                signal: self.schedule(key, kind, at, ctx),
            });
        }
    }
}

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
                if generation != e.gc_gen || !e.is_quiescent() {
                    return;
                }
                let Some(timer) = e.gc.take() else { return };
                ctx.effects.push(Effect::ReleaseSignal(timer.signal));
                if ctx.now < timer.deadline {
                    // A hit moved the deadline. Do not start a new full GC period.
                    e.set_gc(key, Some(timer.deadline), ctx);
                } else {
                    ctx.retired.entry = self.entries.remove(key).map(Box::new);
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
            // An unrepresentable deadline means never collect, even if the
            // previous touch had scheduled a finite deadline.
            let deadline = if e.is_quiescent() {
                now.checked_add(e.opts.gc_time(default_gc))
            } else {
                None
            };
            e.set_gc(&key, deadline, ctx);
        }
        for key in std::mem::take(&mut ctx.refresh_changed) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            // Still fence a timer that raced cancellation and already woke.
            let kind = TimerKind::Refresh(e.refresh_gen.advance());
            if let Some(signal) = e.refresh_signal.take() {
                ctx.effects.push(Effect::ReleaseSignal(signal));
            }
            if let Some(at) = e.opts.refresh_interval().and_then(|d| now.checked_add(d)) {
                e.refresh_signal = Some(e.schedule(&key, kind, at, ctx));
            }
        }
    }
}
