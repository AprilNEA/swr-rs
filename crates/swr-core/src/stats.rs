//! A point-in-time view of one client's cache, shared by all its clones.

/// Returned by [`SwrClient::stats`](crate::SwrClient::stats). Counters are
/// cumulative since client creation and saturate at `u64::MAX`. No keys,
/// values or per-entry metadata are exposed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheStats {
    /// All resident entries, including idle entries and pending first loads.
    pub entries: usize,
    /// Entries eligible for eviction, including those without a finite deadline.
    pub idle_entries: usize,
    /// Current shared read flights, not detached transports or pending writes.
    pub inflight: usize,
    /// Live subscription and observer leases, not direct `fetch` waiters.
    pub subscribers: usize,
    /// Read or refresh attempts coalesced into an existing flight. Excludes
    /// fresh hits and requests deferred behind a write.
    pub deduplicated: u64,
    /// Idle entries removed to enforce the optional capacity bound.
    pub evictions: u64,
    /// Idle entries removed by the GC clock rather than capacity pressure.
    pub expirations: u64,
}
