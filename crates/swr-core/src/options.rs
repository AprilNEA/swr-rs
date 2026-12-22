//! Public option types: read policy, per-query options, mutation options, and
//! host environment events.

use std::time::Duration;

/// Read policy for [`SwrClient::fetch`](crate::SwrClient::fetch).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadPolicy {
    /// Return stale data immediately and refresh in the background; with no
    /// data, wait for the first result. The default.
    #[default]
    StaleWhileRevalidate,
    /// Return a fresh, committed hit or wait for a fetch or authoritative
    /// local write. Never return an optimistic value, even on a fresh hit.
    EnsureFresh,
    /// Never start a request or replace an existing fetcher. A hit still
    /// touches GC and can register the first fetcher. For a side-effect-free
    /// snapshot use [`SwrClient::peek`](crate::SwrClient::peek).
    CacheOnly,
}

/// Per-query options, aggregated across an entry's active subscribers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryOptions {
    /// Freshness window for reads, subscriptions and environment events.
    /// Not a deduplication interval: concurrent reads share an in-flight
    /// request, and explicit refreshes and timer ticks bypass this window.
    /// Default: 2 seconds.
    pub stale_time: Duration,
    /// Idle time before eligibility for GC. Default: 300 seconds. An idle
    /// capacity limit can evict entries earlier, even with `Duration::MAX`.
    /// Invalidating an already idle key does not renew its lifetime.
    pub gc_time: Duration,
    /// Background refresh interval while subscribed. Default: `None`.
    /// The shortest positive interval among active subscribers wins; `None`
    /// and zero disable polling for that subscriber. Unrepresentable deadlines
    /// are not scheduled. Dropping the last polling subscriber cancels its timer.
    ///
    /// Deadlines are measured from the last accepted fetch completion (success
    /// or failure), first enablement, or last timer tick. Subscriber changes
    /// recompute from that anchor rather than postponing polling. An overdue
    /// deadline triggers once, without replaying missed periods. Busy entries
    /// never start an overlapping fetch; a completion restarts the interval.
    pub refresh_interval: Option<Duration>,
    /// Revalidate stale entries on [`SwrEvent::Focus`] broadcasts. Default: `true`.
    pub revalidate_on_focus: bool,
    /// Revalidate stale entries on [`SwrEvent::Online`] broadcasts. Default: `true`.
    pub revalidate_on_online: bool,
    /// Minimum spacing between focus-triggered revalidations (SWR's
    /// `focusThrottleInterval`). Online broadcasts are not throttled.
    /// Default: 5 seconds.
    pub focus_throttle: Duration,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            stale_time: Duration::from_secs(2),
            gc_time: Duration::from_secs(300),
            refresh_interval: None,
            revalidate_on_focus: true,
            revalidate_on_online: true,
            focus_throttle: Duration::from_secs(5),
        }
    }
}

impl QueryOptions {
    /// SWR's `useSWRImmutable`: never revalidate automatically. Data counts
    /// as fresh forever and focus/online broadcasts are ignored; manual
    /// `revalidate()` and `invalidate()` still work.
    #[must_use]
    pub fn immutable() -> Self {
        Self {
            stale_time: Duration::MAX,
            revalidate_on_focus: false,
            revalidate_on_online: false,
            ..Self::default()
        }
    }
}

/// Options for [`SwrClient::mutate`](crate::SwrClient::mutate).
#[derive(Debug)]
pub struct MutateOptions<T> {
    /// Optimistic value written before the mutation future runs.
    pub optimistic: Option<T>,
    /// On error, roll the optimistic write back unless something else wrote in
    /// between. Default: `true`.
    pub rollback_on_error: bool,
    /// Write an `Ok(Some(v))` mutation result into the cache. Default: `true`.
    pub populate: bool,
    /// Revalidate once the last concurrent mutation finishes.
    /// Default: `true`.
    pub revalidate: bool,
}

impl<T> Default for MutateOptions<T> {
    fn default() -> Self {
        Self {
            optimistic: None,
            rollback_on_error: true,
            populate: true,
            revalidate: true,
        }
    }
}

/// Environment events fed by the host via
/// [`SwrClient::broadcast`](crate::SwrClient::broadcast).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwrEvent {
    /// The window or application regained focus.
    Focus,
    /// Network connectivity was restored.
    Online,
}

/// How a successful [`Binding::mutate`](crate::Binding::mutate) affects
/// the cache, independently of what the command returns to its caller.
#[derive(Debug)]
pub enum CacheWrite<T> {
    /// Remove the optimistic overlay without changing committed data or age.
    KeepCommitted,
    /// Install an authoritative value and mark it fresh.
    Replace(T),
    /// Remove the overlay and mark the entry stale. Active queries refetch.
    Invalidate,
}
