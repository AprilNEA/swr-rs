//! Environment-triggered revalidation, unused reads, and timer generations.

use tokio::sync::oneshot;

use super::activity::Intent;
use super::{Effect, EntryCore, Inner, TimerToken, Transition};
use crate::{Instant, QueryKey, SwrEvent};

// Bound work per command even if the executor rejects every replacement.
const REFRESH_RETRY_BATCH: usize = 32;

/// Polling is anchored to a valid fetch commit, first enablement, or a tick.
/// Subscriber changes recompute the deadline without moving that anchor.
pub(super) struct RefreshTimer {
    anchor: Instant,
    deadline: Option<Instant>,
    signal: Option<oneshot::Sender<()>>,
}

impl EntryCore {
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
        let generation = self.refresh_gen.advance();
        if let Some(timer) = self.refresh.take() {
            if let Some(signal) = timer.signal {
                ctx.effects.push(Effect::ReleaseSignal(signal));
            }
        }
        if interval.is_some() {
            self.refresh = Some(RefreshTimer {
                anchor,
                deadline,
                signal: deadline.map(|at| {
                    let (signal, cancel) = oneshot::channel();
                    ctx.effects.push(Effect::ScheduleTimer {
                        token: TimerToken::Refresh(self.id(key), generation),
                        at,
                        cancel,
                    });
                    signal
                }),
            });
        }
    }
}

impl Inner {
    /// A runtime can discard an unpolled future synchronously in `spawn`.
    /// Only retire its own signal here. The next command reapplies the normal
    /// scheduling rules after any changes to subscriptions or completed reads.
    pub(crate) fn abandon_timer(&mut self, token: &TimerToken) -> Option<oneshot::Sender<()>> {
        match token {
            TimerToken::Gc(generation) => self.idle.abandon(*generation),
            TimerToken::Refresh(entry, generation) => {
                let e = self.current_entry(entry)?;
                if *generation != e.refresh_gen {
                    return None;
                }
                let signal = e.refresh.as_mut()?.signal.take()?;
                self.lost_refresh.push_back((entry.clone(), *generation));
                Some(signal)
            }
        }
    }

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
        match token {
            TimerToken::Gc(generation) => self.idle.wake(*generation, &mut self.entries, ctx),
            TimerToken::Refresh(entry, generation) => {
                let Some(e) = self.current_entry(entry) else {
                    return;
                };
                let key = &entry.key;
                if *generation != e.refresh_gen || e.opts.refresh_interval().is_none() {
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
            e.after_touch(&key, default_gc, &mut self.idle, ctx);
        }
        self.idle.enforce(&mut self.entries, ctx);
        for key in std::mem::take(&mut ctx.refresh_changed) {
            let Some(e) = self.entries.get_mut(&key) else {
                continue;
            };
            e.set_refresh(&key, ctx.restart_refresh.as_ref() == Some(&key), ctx);
        }
        // Normal changes take priority. They fence a previously lost timer,
        // including when its last subscription has just gone away.
        for _ in 0..self.lost_refresh.len().min(REFRESH_RETRY_BATCH) {
            let (entry, generation) = self.lost_refresh.pop_front().expect("queued timer");
            if let Some(e) = self.current_entry(&entry) {
                if e.refresh_gen == generation {
                    e.set_refresh(&entry.key, false, ctx);
                }
            }
        }
    }
}

impl EntryCore {
    /// Apply cancellation first: it can make an entry eligible for GC.
    pub(super) fn after_touch(
        &mut self,
        key: &QueryKey,
        default_gc: std::time::Duration,
        idle: &mut super::IdleQueue,
        ctx: &mut Transition,
    ) {
        if self.cancel_unused(ctx) {
            ctx.mark_notify(key);
        }
        idle.touch(key, self, ctx.now, default_gc);
    }
}
