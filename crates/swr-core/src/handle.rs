//! [`QueryHandle`]: the RAII subscription handle.

use std::marker::PhantomData;
use std::sync::Weak;

use tokio::sync::watch;

use crate::client::Shared;
use crate::error::Closed;
use crate::key::QueryKey;
use crate::machine::{Event, Revalidate, SubscriptionId};
use crate::marker::{MaybeSend, MaybeSync};
use crate::snapshot::{QueryState, Snapshot};

type Invariant<T> = PhantomData<fn(T) -> T>;

/// Scheduling decision for a manual refresh, not the loader's eventual result.
/// Observe the query for the new data or error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RevalidateOutcome {
    /// A new request was scheduled.
    Started,
    /// A request is already running for this key.
    AlreadyInFlight,
    /// One refresh will run after all outstanding writes settle. Repeated
    /// requests coalesce, even across a new write or local `set`.
    Deferred,
    /// The entry exists, but has no registered loader.
    NoFetcher,
    /// There is no current entry, for example after garbage collection.
    NoEntry,
    /// The weak refresh capability outlived the client.
    ClientGone,
}

/// A long-lived subscription to one key. Dropping the handle unsubscribes.
///
/// The intended consumption pattern is `snapshot()` + `changed().await`: a
/// server loop awaits `changed` and re-reads the snapshot; a UI adapter sets a
/// signal after each `changed`.
///
/// Both types must match the exact types registered with the cache, even
/// when one function pointer type is a subtype of another.
///
/// ```compile_fail,E0308
/// use swr_core::QueryHandle;
/// fn change_data(h: QueryHandle<fn(&str), ()>) {
///     let _: QueryHandle<fn(&'static str), ()> = h;
/// }
/// ```
/// ```compile_fail,E0308
/// use swr_core::QueryHandle;
/// fn change_error(h: QueryHandle<(), fn(&str)>) {
///     let _: QueryHandle<(), fn(&'static str)> = h;
/// }
/// ```
#[must_use = "dropping the handle immediately unsubscribes from the query"]
pub struct QueryHandle<T, E> {
    rx: watch::Receiver<Snapshot>,
    sub_id: SubscriptionId,
    revalidator: Revalidator,
    // The erased channel must retain its original (T, E) identity.
    invariant: Invariant<(T, E)>,
}

impl<T, E> QueryHandle<T, E>
where
    T: MaybeSend + MaybeSync + 'static,
    E: MaybeSend + MaybeSync + 'static,
{
    pub(crate) fn new(
        rx: watch::Receiver<Snapshot>,
        key: QueryKey,
        sub_id: SubscriptionId,
        shared: Weak<Shared>,
    ) -> Self {
        Self {
            rx,
            sub_id,
            revalidator: Revalidator { shared, key },
            invariant: PhantomData,
        }
    }

    /// Read the current state without taking the state machine lock.
    #[must_use]
    pub fn snapshot(&self) -> QueryState<T, E> {
        QueryState::from_snapshot(self.rx.borrow().clone())
    }

    /// Wait until the state changed since last seen. Watch semantics: only
    /// "changed" is guaranteed; intermediate states may be skipped.
    ///
    /// Observing many keys: one task per handle is the intended
    /// baseline. To multiplex N handles in a single task, race their
    /// `changed()` futures — they are cancel-safe (nothing is marked seen
    /// unless the future completes), so dropping and re-creating them each
    /// round loses no notifications. `tokio::select!` covers fixed sets;
    /// for dynamic N, box the futures and race them with
    /// `futures::future::select_all` or a small `poll_fn` loop, then re-read
    /// `snapshot()` on whichever woke.
    ///
    /// # Errors
    ///
    /// Returns [`Closed`] when the entry or its client is gone.
    pub async fn changed(&mut self) -> Result<(), Closed> {
        self.rx.changed().await.map_err(|_| Closed)
    }

    /// Request a refresh, sharing a running read or deferring behind writes.
    pub fn revalidate(&self) -> RevalidateOutcome {
        self.revalidator.revalidate()
    }

    /// A clonable refresh capability bound to this handle's client and key.
    ///
    /// It does not keep the client or subscription alive.
    #[must_use]
    pub fn revalidator(&self) -> Revalidator {
        self.revalidator.clone()
    }

    /// The subscribed key.
    #[must_use]
    pub fn key(&self) -> &QueryKey {
        self.revalidator.key()
    }
}

/// A clonable refresh capability bound to one client and query key.
///
/// This holds only a weak client reference, not a subscription. Revalidation
/// is a no-op after the client is dropped, and does not recreate a GC'd entry.
#[derive(Clone)]
pub struct Revalidator {
    shared: Weak<Shared>,
    key: QueryKey,
}

impl Revalidator {
    /// Request a refresh without keeping the client alive or creating an entry.
    pub fn revalidate(&self) -> RevalidateOutcome {
        let Some(shared) = self.shared.upgrade() else {
            return RevalidateOutcome::ClientGone;
        };
        shared.dispatch(Revalidate(self.key.clone()))
    }

    /// The query key targeted by this refresh capability.
    #[must_use]
    pub fn key(&self) -> &QueryKey {
        &self.key
    }
}

/// A read-only subscription to one query key.
///
/// Use [`Self::snapshot`] and [`Self::changed`] to observe cached state without
/// a refresh capability. Dropping the observer unsubscribes and allows normal GC.
#[must_use = "dropping the observer immediately unsubscribes from the query"]
pub struct Observer<Q: crate::Resource> {
    handle: QueryHandle<Q::Data, Q::ReadError>,
}

impl<Q: crate::Resource> Observer<Q> {
    pub(crate) fn new(handle: QueryHandle<Q::Data, Q::ReadError>) -> Self {
        Self { handle }
    }

    /// The current state, read synchronously and without locking the state machine.
    #[must_use]
    pub fn snapshot(&self) -> QueryState<Q::Data, Q::ReadError> {
        self.handle.snapshot()
    }

    /// Wait for a state change; intermediate states may be skipped.
    ///
    /// This is cancel-safe, with the same watch semantics as
    /// [`QueryHandle::changed`].
    ///
    /// # Errors
    ///
    /// Returns [`Closed`] when the entry or its client is gone.
    pub async fn changed(&mut self) -> Result<(), Closed> {
        self.handle.changed().await
    }
}

impl<T, E> Drop for QueryHandle<T, E> {
    fn drop(&mut self) {
        if let Some(shared) = self.revalidator.shared.upgrade() {
            shared.dispatch(Event::Unsubscribe {
                key: self.revalidator.key.clone(),
                sub_id: self.sub_id,
            });
        }
    }
}
