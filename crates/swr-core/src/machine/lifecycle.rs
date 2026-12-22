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

/// Polling is anchored to a valid fetch commit, first enablement, or a tick.
/// Subscriber changes recompute the deadline without moving that anchor.
pub(super) struct RefreshTimer {
    anchor: Instant,
    deadline: Option<Instant>,
    signal: Option<oneshot::Sender<()>>,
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

    fn set_refresh(&mut self, key: &QueryKey, restart: bool, ctx: &mut Transition) {
        let interval = self.opts.refresh_interval();
        let anchor = if restart {
            ctx.now
        } else {
            self.refresh.as_ref().map_or(ctx.now, |timer| timer.anchor)
        };
        let deadline = interval.and_then(|interval| anchor.checked_add(interval));
        if interval.is_some() {
            if let Some(timer) = &self.refresh {
                let both_due = !restart
                    && timer.deadline.is_some_and(|at| at <= ctx.now)
                    && deadline.is_some_and(|at| at <= ctx.now);
                if timer.anchor == anchor
                    && (timer.deadline == deadline || both_due)
                    && (deadline.is_none() || timer.signal.is_some())
                {
                    return;
                }
            }
        }
        // Fence callbacks that have already escaped the cancelled sleeper.
        let kind = TimerKind::Refresh(self.refresh_gen.advance());
        if let Some(timer) = self.refresh.take() {
            if let Some(signal) = timer.signal {
                ctx.effects.push(Effect::ReleaseSignal(signal));
            }
        }
        if interval.is_some() {
            self.refresh = Some(RefreshTimer {
                anchor,
                deadline,
                signal: deadline.map(|at| self.schedule(key, kind, at, ctx)),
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
                let Some(timer) = &mut e.refresh else { return };
                if !timer.deadline.is_some_and(|at| ctx.now >= at) {
                    return;
                }
                let Some(signal) = timer.signal.take() else {
                    return;
                };
                ctx.effects.push(Effect::ReleaseSignal(signal));
                // Skip missed periods: a delayed tick triggers at most one fetch.
                timer.anchor = ctx.now;
                timer.deadline = None;
                // A busy entry or one without a loader only re-arms the timer.
                if e.start_fetch(key, Intent::Consumer, ctx).is_some() {
                    ctx.mark_touched(key);
                }
                ctx.mark_refresh_changed(key);
            }
        }
    }

    pub(super) fn post_rules(&mut self, ctx: &mut Transition) {
        let default_gc = self.defaults.gc_time;
        for key in std::mem::take(&mut ctx.touched) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            e.after_touch(&key, default_gc, ctx);
        }
        for key in std::mem::take(&mut ctx.refresh_changed) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            e.set_refresh(&key, ctx.restart_refresh.as_ref() == Some(&key), ctx);
        }
    }
}

impl EntryCore {
    /// Apply cancellation first: it can make an entry eligible for GC.
    pub(super) fn after_touch(
        &mut self,
        key: &QueryKey,
        default_gc: std::time::Duration,
        ctx: &mut Transition,
    ) {
        if self.cancel_unused(ctx) {
            ctx.mark_notify(key);
        }
        // An unrepresentable deadline revokes any previous finite deadline.
        let deadline = if self.is_quiescent() {
            ctx.now.checked_add(self.opts.gc_time(default_gc))
        } else {
            None
        };
        self.set_gc(key, deadline, ctx);
    }
}
