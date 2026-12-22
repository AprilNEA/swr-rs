//! Externally visible entry state: the erased [`Snapshot`] carried
//! by the watch channel, and its typed view [`QueryState`].

use std::fmt;
use std::sync::Arc;

use crate::Instant;
use crate::erased::{ErasedValue, downcast_value};
use crate::machine::SnapshotVersion;
use crate::marker::{MaybeSend, MaybeSync};

/// Type-erased, watch-channel-visible state of one entry.
///
/// Reading a snapshot never touches the state machine lock.
#[derive(Clone)]
pub struct Snapshot {
    /// Current data, if any.
    pub data: Option<ErasedValue>,
    /// Latest fetch error, if any. May coexist with `data`.
    pub error: Option<ErasedValue>,
    /// Seq of the last committed value, independent of the displayed overlay.
    pub data_seq: u64,
    /// Whether the displayed data is an unconfirmed optimistic value.
    pub is_optimistic: bool,
    /// Sequence of the latest failed fetch. Mutation errors never set this.
    pub error_seq: u64,
    pub(crate) interrupted_seq: u64,
    /// Seq of the in-flight request, if any.
    pub inflight: Option<u64>,
    /// Whether an async mutation is in progress.
    pub is_mutating: bool,
    /// Instant of the last authoritative write to `data` (commit or populate;
    /// optimistic writes do not move it).
    pub updated_at: Option<Instant>,
    /// Monotonic notification version. Guards the watch channel against a
    /// stale `Notify` overtaking a newer one across batches (see the notify
    /// version guard in the client shell).
    pub(crate) version: SnapshotVersion,
    /// An explicit invalidation has not yet been satisfied by a fresh commit.
    pub(crate) invalidated: bool,
}

impl Snapshot {
    pub(crate) fn empty() -> Self {
        Self {
            data: None,
            error: None,
            data_seq: 0,
            is_optimistic: false,
            error_seq: 0,
            interrupted_seq: 0,
            inflight: None,
            is_mutating: false,
            updated_at: None,
            version: SnapshotVersion::default(),
            invalidated: false,
        }
    }

    /// A request is in flight (first load or background refresh).
    #[must_use]
    pub fn is_validating(&self) -> bool {
        self.inflight.is_some()
    }

    /// First load: fetching with no data yet.
    #[must_use]
    pub fn is_loading(&self) -> bool {
        self.is_validating() && self.data.is_none()
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("has_data", &self.data.is_some())
            .field("has_error", &self.error.is_some())
            .field("data_seq", &self.data_seq)
            .field("is_optimistic", &self.is_optimistic)
            .field("error_seq", &self.error_seq)
            .field("inflight", &self.inflight)
            .field("is_mutating", &self.is_mutating)
            .field("updated_at", &self.updated_at)
            .field("version", &self.version)
            .field("invalidated", &self.invalidated)
            .finish()
    }
}

/// Typed view of a [`Snapshot`].
pub struct QueryState<T, E> {
    /// Current data.
    pub data: Option<Arc<T>>,
    /// Latest fetch error. May coexist with `data`.
    pub error: Option<Arc<E>>,
    /// First load: no data yet and a request in flight.
    pub is_loading: bool,
    /// Any request in flight (first load or background refresh).
    pub is_validating: bool,
    /// Whether the displayed data is an unconfirmed optimistic value.
    ///
    /// This can remain true after a mutation finishes without populating the
    /// cache; it is independent of [`Self::is_mutating`].
    pub is_optimistic: bool,
    /// Whether an async mutation is in progress, with or without optimistic data.
    ///
    /// This is independent of read activity reported by [`Self::is_validating`].
    pub is_mutating: bool,
    /// Instant of the last authoritative write to `data`.
    pub updated_at: Option<Instant>,
}

impl<T, E> QueryState<T, E>
where
    T: MaybeSend + MaybeSync + 'static,
    E: MaybeSend + MaybeSync + 'static,
{
    pub(crate) fn from_snapshot(snapshot: Snapshot) -> Self {
        Self {
            is_loading: snapshot.is_loading(),
            is_validating: snapshot.is_validating(),
            is_optimistic: snapshot.is_optimistic,
            is_mutating: snapshot.is_mutating,
            updated_at: snapshot.updated_at,
            data: snapshot.data.map(downcast_value::<T>),
            error: snapshot.error.map(downcast_value::<E>),
        }
    }
}

// Manual impl: `Arc` clones must not require `T: Clone`.
impl<T, E> Clone for QueryState<T, E> {
    fn clone(&self) -> Self {
        Self {
            data: self.data.clone(),
            error: self.error.clone(),
            is_loading: self.is_loading,
            is_validating: self.is_validating,
            is_optimistic: self.is_optimistic,
            is_mutating: self.is_mutating,
            updated_at: self.updated_at,
        }
    }
}

// Manual impl: presence-only output without requiring `T: Debug`.
impl<T, E> fmt::Debug for QueryState<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryState")
            .field("has_data", &self.data.is_some())
            .field("has_error", &self.error.is_some())
            .field("is_loading", &self.is_loading)
            .field("is_validating", &self.is_validating)
            .field("is_optimistic", &self.is_optimistic)
            .field("is_mutating", &self.is_mutating)
            .field("updated_at", &self.updated_at)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_state_preserves_flags_without_value_trait_bounds() {
        struct Value;
        struct Error;

        let state = QueryState::<Value, Error>::from_snapshot(Snapshot {
            data: Some(Arc::new(Value)),
            is_optimistic: true,
            is_mutating: true,
            ..Snapshot::empty()
        });
        let cloned = state.clone();
        assert!(cloned.is_optimistic);
        assert!(cloned.is_mutating);
        let debug = format!("{cloned:?}");
        assert!(debug.contains("is_optimistic: true"));
        assert!(debug.contains("is_mutating: true"));
    }
}
