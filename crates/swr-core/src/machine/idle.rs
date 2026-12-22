//! Idle retention is per entry; the next GC wake belongs to the client.
//! There is at most one deadline record per idle entry, even after hot hits.

use std::collections::{BTreeMap, HashMap};

use tokio::sync::oneshot;

use super::identity::IdleOrder;
use super::{Effect, EntryCore, GcGeneration, Incarnation, TimerToken, Transition};
use crate::{Instant, QueryKey};

// Bound work per lock acquisition. A due backlog gets another immediate wake.
const GC_BATCH: usize = 256;

struct Expiry {
    queued: Instant,
    deadline: Instant,
}

#[derive(Default)]
pub(super) struct Idle {
    expiry: Option<Expiry>,
    order: IdleOrder,
}

struct Capacity {
    max: usize,
    next: IdleOrder,
    oldest: BTreeMap<IdleOrder, QueryKey>,
}

struct Alarm {
    at: Instant,
    // None while the existing task is waking to pick up an earlier deadline.
    signal: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
pub(super) struct IdleQueue {
    // Incarnations are unique across the client, including for tied deadlines.
    deadlines: BTreeMap<(Instant, Incarnation), QueryKey>,
    capacity: Option<Capacity>,
    alarm: Option<Alarm>,
    generation: GcGeneration,
    changed: bool,
    pub(super) len: usize,
    pub(super) evictions: u64,
    pub(super) expirations: u64,
}

impl super::Inner {
    /// Claim the latest deadline and its signal together. An empty queue or
    /// a superseded generation means cancellation, not a reschedule.
    pub(crate) fn resume_gc(
        &mut self,
        token: &mut TimerToken,
    ) -> Option<(Instant, oneshot::Receiver<()>)> {
        let TimerToken::Gc(generation) = token else {
            return None;
        };
        let alarm = self.idle.alarm.as_mut()?;
        if *generation != self.idle.generation || alarm.signal.is_some() {
            return None;
        }
        let (signal, cancel) = oneshot::channel();
        alarm.signal = Some(signal);
        *generation = self.idle.generation.advance();
        Some((alarm.at, cancel))
    }
}

impl IdleQueue {
    pub(super) fn abandon(&mut self, generation: GcGeneration) -> Option<oneshot::Sender<()>> {
        if generation != self.generation {
            return None;
        }
        let alarm = self.alarm.take()?;
        self.changed = true;
        alarm.signal
    }

    pub(super) fn new(limit: Option<usize>) -> Self {
        Self {
            capacity: limit.map(|max| Capacity {
                max,
                next: IdleOrder::default(),
                oldest: BTreeMap::new(),
            }),
            ..Self::default()
        }
    }

    pub(super) fn bounded(&self) -> bool {
        self.capacity.is_some()
    }

    /// Only dormant entries can be selected by either index. An infinite
    /// lifetime exempts an entry from time expiry, not from a capacity limit.
    pub(super) fn touch(
        &mut self,
        key: &QueryKey,
        entry: &mut EntryCore,
        now: Instant,
        default_gc: std::time::Duration,
    ) {
        if !entry.is_quiescent() {
            if let Some(idle) = entry.idle.take() {
                self.len -= 1;
                if let Some(limit) = &mut self.capacity {
                    limit.oldest.remove(&idle.order);
                }
                if let Some(expiry) = idle.expiry {
                    self.deadlines.remove(&(expiry.queued, entry.incarnation));
                    self.changed = true;
                }
            }
            return;
        }

        let deadline = now.checked_add(entry.opts.gc_time(default_gc));
        let idle = entry.idle.get_or_insert_with(|| {
            self.len += 1;
            Idle::default()
        });
        if let Some(limit) = &mut self.capacity {
            limit.oldest.remove(&idle.order);
            idle.order = limit.next.advance();
            limit.oldest.insert(idle.order, key.clone());
        }
        if let (Some(expiry), Some(at)) = (&mut idle.expiry, deadline) {
            if expiry.queued <= at {
                // Do not churn the tree or spawn more sleepers on hot reads.
                expiry.deadline = at;
                return;
            }
        }
        if let Some(expiry) = idle.expiry.take() {
            self.deadlines.remove(&(expiry.queued, entry.incarnation));
            self.changed = true;
        }
        if let Some(at) = deadline {
            self.deadlines.insert((at, entry.incarnation), key.clone());
            idle.expiry = Some(Expiry {
                queued: at,
                deadline: at,
            });
            self.changed |= self.alarm.as_ref().is_none_or(|alarm| at < alarm.at);
        }
    }

    pub(super) fn enforce(
        &mut self,
        entries: &mut HashMap<QueryKey, EntryCore>,
        ctx: &mut Transition,
    ) {
        if let Some(limit) = &mut self.capacity {
            while limit.oldest.len() > limit.max {
                let (_, key) = limit.oldest.pop_first().expect("over capacity");
                let entry = entries
                    .remove(&key)
                    .expect("idle index refers to a live entry");
                debug_assert!(entry.is_quiescent());
                if let Some(expiry) = entry.idle.as_ref().and_then(|i| i.expiry.as_ref()) {
                    self.deadlines.remove(&(expiry.queued, entry.incarnation));
                    self.changed = true;
                }
                self.len -= 1;
                self.evictions = self.evictions.saturating_add(1);
                ctx.retired.entries.push(entry);
            }
        }
        if !self.changed {
            return;
        }
        self.changed = false;
        let next = self.deadlines.first_key_value().map(|(&(at, _), _)| at);
        if let (Some(alarm), Some(at)) = (&mut self.alarm, next) {
            if at < alarm.at {
                alarm.at = at;
                if let Some(signal) = alarm.signal.take() {
                    ctx.effects.push(Effect::ReleaseSignal(signal));
                }
            }
            return;
        }
        if let Some(signal) = self.alarm.take().and_then(|old| old.signal) {
            ctx.effects.push(Effect::ReleaseSignal(signal));
        }
        if let Some(at) = next {
            let (signal, cancel) = oneshot::channel();
            self.alarm = Some(Alarm {
                at,
                signal: Some(signal),
            });
            ctx.effects.push(Effect::ScheduleTimer {
                token: TimerToken::Gc(self.generation.advance()),
                at,
                cancel,
            });
        }
    }

    pub(super) fn wake(
        &mut self,
        generation: GcGeneration,
        entries: &mut HashMap<QueryKey, EntryCore>,
        ctx: &mut Transition,
    ) {
        if generation != self.generation {
            return;
        }
        let Some(alarm) = self.alarm.take() else {
            return;
        };
        if let Some(signal) = alarm.signal {
            ctx.effects.push(Effect::ReleaseSignal(signal));
        }
        self.changed = true;
        for _ in 0..GC_BATCH {
            let Some(first) = self.deadlines.first_entry() else {
                break;
            };
            let (queued, incarnation) = *first.key();
            if queued > ctx.now {
                break;
            }
            let key = first.remove();
            let std::collections::hash_map::Entry::Occupied(mut slot) = entries.entry(key) else {
                continue;
            };
            let e = slot.get_mut();
            if e.incarnation != incarnation || !e.is_quiescent() {
                continue;
            }
            let idle = e.idle.as_mut().expect("only idle entries are queued");
            let expiry = idle.expiry.as_mut().expect("queued deadline");
            if expiry.deadline > ctx.now {
                expiry.queued = expiry.deadline;
                self.deadlines
                    .insert((expiry.queued, incarnation), slot.key().clone());
                continue;
            }
            if let Some(limit) = &mut self.capacity {
                limit.oldest.remove(&idle.order);
            }
            self.len -= 1;
            self.expirations = self.expirations.saturating_add(1);
            ctx.retired.entries.push(slot.remove());
        }
    }
}

#[cfg(test)]
impl IdleQueue {
    pub(super) fn check(&self, entries: &HashMap<QueryKey, EntryCore>) {
        let mut finite = 0;
        for (key, entry) in entries {
            assert_eq!(entry.idle.is_some(), entry.is_quiescent());
            let Some(idle) = &entry.idle else { continue };
            if let Some(limit) = &self.capacity {
                assert_eq!(limit.oldest.get(&idle.order), Some(key));
            }
            if let Some(expiry) = &idle.expiry {
                finite += 1;
                assert!(expiry.queued <= expiry.deadline);
                assert_eq!(
                    self.deadlines.get(&(expiry.queued, entry.incarnation)),
                    Some(key)
                );
            }
        }
        if let Some(limit) = &self.capacity {
            assert!(self.len <= limit.max);
            assert_eq!(limit.oldest.len(), self.len);
        }
        assert_eq!(finite, self.deadlines.len());
        assert_eq!(self.alarm.is_none(), self.deadlines.is_empty());
        if let Some(alarm) = &self.alarm {
            assert!(self.deadlines.keys().all(|(at, _)| alarm.at <= *at));
        }
    }
}
