//! [`SwrClient`]: the public headless client and the async shell
//! that executes the state machine's effects.

use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::watch;

use crate::erased::{ErasedCompare, ErasedFetcher, ErasedValue, downcast_value, erased_eq};
use crate::error::FetchError;
use crate::fetcher::{self, Fetcher};
use crate::handle::QueryHandle;
use crate::key::{IntoKeyPrefix, IntoQueryKey, QueryKey};
use crate::machine::{Event, Inner, Invalidation, Outcome, ReadOutcome, Registration};
use crate::marker::{MaybeSend, MaybeSync};
use crate::options::{QueryOptions, ReadPolicy, SwrEvent};
use crate::runtime::Runtime;
use crate::snapshot::{QueryState, Snapshot};

mod dispatch;
mod mutation;
mod resource;
#[cfg(test)]
mod tests;

pub use resource::{Binding, RemoteResource, Resource};

/// Controls whether shared reads continue after their consumers leave.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CancellationPolicy {
    /// Detached reads finish and populate the cache even with no consumers.
    #[default]
    KeepRunning,
    /// Abort a shared read when its last subscriber or direct waiter leaves.
    /// Explicit background reads and mutations are not canceled.
    CancelWhenUnused,
}

/// Shared core: the single `Inner` lock, the runtime, and the global
/// default options.
pub(crate) struct Shared {
    inner: Mutex<Inner>,
    runtime: Arc<dyn Runtime>,
    defaults: QueryOptions,
}

/// The headless SWR client. Cheap to clone; all clones share one
/// cache.
#[derive(Clone)]
pub struct SwrClient {
    shared: Arc<Shared>,
}

/// Builder for [`SwrClient`], overriding the global default [`QueryOptions`].
#[must_use = "call build to create a client with these options"]
#[derive(Debug, Default)]
pub struct SwrClientBuilder {
    defaults: QueryOptions,
    cancellation_policy: CancellationPolicy,
}

impl SwrClientBuilder {
    /// Override the global default options used by `fetch` reads and as the
    /// aggregation fallback.
    pub fn default_options(mut self, defaults: QueryOptions) -> Self {
        self.defaults = defaults;
        self
    }

    /// Choose the shared-read cancellation policy. Defaults to
    /// [`CancellationPolicy::KeepRunning`]. With `CancelWhenUnused`, dropping
    /// the last subscriber or pending direct read aborts the entire flight,
    /// including retry backoff, without publishing a fetch error. Stale data
    /// is retained. Immediate stale-while-revalidate refreshes, explicit idle
    /// revalidation/prefetch intent, and mutations continue in the background.
    pub fn cancellation_policy(mut self, policy: CancellationPolicy) -> Self {
        self.cancellation_policy = policy;
        self
    }

    /// Build the client on the given runtime.
    pub fn build(self, runtime: Arc<dyn Runtime>) -> SwrClient {
        SwrClient {
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner::with_cancellation_policy(
                    self.defaults.clone(),
                    self.cancellation_policy,
                )),
                runtime,
                defaults: self.defaults,
            }),
        }
    }
}

/// Weak counterpart of [`SwrClient`].
///
/// Dependent-query fetchers — fetchers that call back into the client for
/// other keys — must capture this instead of a strong client: fetchers are
/// stored inside the cache, so a strong capture would form a reference cycle
/// (`Shared → fetcher → Shared`) keeping the whole cache and its timers alive
/// after the last external client drops.
#[derive(Clone)]
pub struct WeakSwrClient {
    shared: Weak<Shared>,
}

impl WeakSwrClient {
    /// Upgrade to a usable client. `None` once every strong [`SwrClient`]
    /// has been dropped.
    #[must_use]
    pub fn upgrade(&self) -> Option<SwrClient> {
        self.shared.upgrade().map(|shared| SwrClient { shared })
    }
}

/// A direct waiter remains registered across wait-loop pokes and mutation
/// interruptions. Incarnation fencing makes a late drop harmless after GC.
struct WaiterGuard {
    shared: Weak<Shared>,
    key: QueryKey,
    incarnation: u64,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            shared.dispatch(Event::WaiterDropped {
                key: self.key.clone(),
                incarnation: self.incarnation,
            });
        }
    }
}

/// Outcome of one pass through the wait loop.
enum WaitOutcome {
    Data(ErasedValue),
    Error(ErasedValue),
    Closed,
}

impl SwrClient {
    /// Create a client with default options on the given runtime.
    pub fn new(runtime: Arc<dyn Runtime>) -> Self {
        Self::builder().build(runtime)
    }

    /// Start building a client with custom defaults.
    pub fn builder() -> SwrClientBuilder {
        SwrClientBuilder::default()
    }

    /// A weak handle for dependent-query fetchers: fetchers
    /// that fetch other keys capture this and [`upgrade`](WeakSwrClient::upgrade)
    /// per call. The dependency graph between keys must stay acyclic — a key
    /// that (transitively) fetches itself parks as a never-completing flight
    /// (the core does not detect cycles; caller timeouts are the backstop).
    #[must_use]
    pub fn downgrade(&self) -> WeakSwrClient {
        WeakSwrClient {
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// One-shot read (the headless main interface). Behavior per
    /// [`ReadPolicy`].
    ///
    /// The core applies no timeout: wrap the returned future in
    /// `tokio::time::timeout` or an equivalent if you need one. The fetch
    /// itself is detached by default. See [`CancellationPolicy`] to opt into
    /// aborting reads when their last consumer leaves.
    ///
    /// # Errors
    ///
    /// Returns [`FetchError::Miss`] for an empty cache-only read or
    /// [`FetchError::Fetch`] when the requested data could not be loaded.
    pub async fn fetch<K, T, E, F>(
        &self,
        key: K,
        fetcher: F,
        policy: ReadPolicy,
    ) -> Result<Arc<T>, FetchError<E>>
    where
        K: IntoQueryKey<T, E> + Clone + MaybeSend + MaybeSync + 'static,
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
        F: Fetcher<K, T, E>,
    {
        self.fetch_inner(
            QueryKey::dynamic(key.clone()),
            fetcher::erase(key, fetcher),
            policy,
            None,
        )
        .await
    }

    /// [`SwrClient::fetch`] with structural sharing: commits whose
    /// value equals the cached one (per `T: PartialEq`) keep the existing
    /// `Arc`, so consumers can detect "content unchanged" with
    /// [`Arc::ptr_eq`]. Freshness, seq progression, and notifications are
    /// unaffected. Equality runs under the cache lock, so `T::eq` must not
    /// call back into the same cache.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::fetch`].
    pub async fn fetch_eq<K, T, E, F>(
        &self,
        key: K,
        fetcher: F,
        policy: ReadPolicy,
    ) -> Result<Arc<T>, FetchError<E>>
    where
        K: IntoQueryKey<T, E> + Clone + MaybeSend + MaybeSync + 'static,
        T: PartialEq + MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
        F: Fetcher<K, T, E>,
    {
        self.fetch_inner(
            QueryKey::dynamic(key.clone()),
            fetcher::erase(key, fetcher),
            policy,
            Some(erased_eq::<T>()),
        )
        .await
    }

    async fn fetch_inner<T, E>(
        &self,
        query_key: QueryKey,
        erased: ErasedFetcher,
        policy: ReadPolicy,
        compare: Option<ErasedCompare>,
    ) -> Result<Arc<T>, FetchError<E>>
    where
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        loop {
            let outcome = self.shared.dispatch(Event::Read {
                policy,
                query: Registration {
                    key: query_key.clone(),
                    fetcher: Some(Arc::clone(&erased)),
                    compare: compare.clone(),
                    opts: self.shared.defaults.clone(),
                },
            });
            let Outcome::Read(read) = outcome else {
                unreachable!("Read events yield Read outcomes");
            };
            match read {
                ReadOutcome::Ready(snapshot) => return ready_result(snapshot),
                ReadOutcome::NoFetcher => return Err(FetchError::NoFetcher),
                ReadOutcome::Wait {
                    target,
                    incarnation,
                    rx,
                } => {
                    let _waiter = incarnation.map(|incarnation| WaiterGuard {
                        shared: Arc::downgrade(&self.shared),
                        key: query_key.clone(),
                        incarnation,
                    });
                    match self.wait(rx, target, &query_key).await {
                        WaitOutcome::Data(value) => return Ok(downcast_value(value)),
                        WaitOutcome::Error(error) => {
                            return Err(FetchError::Fetch(downcast_value(error)));
                        }
                        // The entry was GC'd mid-wait. Re-issue the full
                        // read — the rebuilt entry restarts its seq space, so
                        // the old target must be replaced, not reused.
                        WaitOutcome::Closed => {}
                    }
                }
            }
        }
    }

    /// Wait for a committed result on the watch channel. Drop the snapshot
    /// borrow before requesting another flight so dispatch can publish an
    /// update immediately. No lock is held across `changed().await`.
    async fn wait(
        &self,
        mut rx: watch::Receiver<Snapshot>,
        target: u64,
        key: &QueryKey,
    ) -> WaitOutcome {
        loop {
            let poke = {
                let snapshot = rx.borrow_and_update();
                if !snapshot.is_optimistic && snapshot.data_seq >= target {
                    // `>=`, not `==`: a newer local write satisfies the wait
                    // just as well.
                    let value = snapshot
                        .data
                        .clone()
                        .expect("data_seq advanced implies data present");
                    return WaitOutcome::Data(value);
                }
                if snapshot.error_seq >= target {
                    // A newer attempt's failure is also a complete result not
                    // older than the target. Mutation errors never set
                    // error_seq, so they are never returned here.
                    let error = snapshot
                        .error
                        .clone()
                        .expect("error_seq advanced implies error present");
                    return WaitOutcome::Error(error);
                }
                snapshot.inflight.is_none() && !snapshot.is_mutating
            };
            if poke {
                // Revalidation deduplicates pokes. Always park before rechecking.
                self.shared.dispatch(Event::WaitPoke { key: key.clone() });
            }
            if rx.changed().await.is_err() {
                return WaitOutcome::Closed;
            }
        }
    }

    /// Inspect the current entry without creating it, registering a loader,
    /// starting I/O or extending its GC deadline. `None` means no entry;
    /// a pending first load has a state but no data yet.
    pub fn peek<K, T, E>(&self, key: K) -> Option<QueryState<T, E>>
    where
        K: IntoQueryKey<T, E>,
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        self.peek_inner(&QueryKey::dynamic(key))
    }

    fn peek_inner<T, E>(&self, key: &QueryKey) -> Option<QueryState<T, E>>
    where
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        let snapshot = self.shared.inner.lock().peek(key);
        snapshot.map(QueryState::from_snapshot)
    }

    /// Long-lived subscription; returns the RAII [`QueryHandle`].
    pub fn subscribe<K, T, E, F>(&self, key: K, fetcher: F, opts: QueryOptions) -> QueryHandle<T, E>
    where
        K: IntoQueryKey<T, E> + Clone + MaybeSend + MaybeSync + 'static,
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
        F: Fetcher<K, T, E>,
    {
        let query_key = QueryKey::dynamic(key.clone());
        let erased = fetcher::erase(key, fetcher);
        self.subscribe_inner(query_key, Some(erased), opts, None)
    }

    /// Observer-only subscription: watch a key without providing a
    /// fetcher — for entries fed purely by [`SwrClient::set`] / mutations, or
    /// when another call site already owns the fetcher registration
    /// (fetcher last-wins makes re-supplying closures per subscription a
    /// footgun).
    ///
    /// While the entry has no stored fetcher, revalidation requests are inert
    /// and reads without data yield
    /// [`FetchError::NoFetcher`](crate::FetchError::NoFetcher); the first
    /// `fetch`/`subscribe` that supplies a fetcher makes them live.
    pub fn observe<K, T, E>(&self, key: K, opts: QueryOptions) -> QueryHandle<T, E>
    where
        K: IntoQueryKey<T, E>,
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        self.subscribe_inner(QueryKey::dynamic(key), None, opts, None)
    }

    /// [`SwrClient::subscribe`] with structural sharing: commits whose
    /// value equals the cached one (per `T: PartialEq`) keep the existing
    /// `Arc`. A subscriber can then skip rebuilding downstream views with an
    /// O(1) [`Arc::ptr_eq`] check on the snapshot data. Notifications still
    /// fire on every commit. As with [`Self::fetch_eq`], `T::eq` must not
    /// call back into the same cache.
    pub fn subscribe_eq<K, T, E, F>(
        &self,
        key: K,
        fetcher: F,
        opts: QueryOptions,
    ) -> QueryHandle<T, E>
    where
        K: IntoQueryKey<T, E> + Clone + MaybeSend + MaybeSync + 'static,
        T: PartialEq + MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
        F: Fetcher<K, T, E>,
    {
        let query_key = QueryKey::dynamic(key.clone());
        let erased = fetcher::erase(key, fetcher);
        self.subscribe_inner(query_key, Some(erased), opts, Some(erased_eq::<T>()))
    }

    fn subscribe_inner<T, E>(
        &self,
        query_key: QueryKey,
        fetcher: Option<ErasedFetcher>,
        opts: QueryOptions,
        compare: Option<ErasedCompare>,
    ) -> QueryHandle<T, E>
    where
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        let outcome = self.shared.dispatch(Event::Subscribe(Registration {
            key: query_key.clone(),
            fetcher,
            compare,
            opts,
        }));
        let Outcome::Subscribed { sub_id, rx } = outcome else {
            unreachable!("Subscribe events yield Subscribed outcomes");
        };
        QueryHandle::new(rx, query_key, sub_id, Arc::downgrade(&self.shared))
    }

    /// Synchronous local write — SWR's `mutate(key, data, { revalidate: false })`.
    /// Counts as fresh, authoritative data and discards any in-flight
    /// request for the key.
    pub fn set<K, T, E>(&self, key: K, value: T)
    where
        K: IntoQueryKey<T, E>,
        T: MaybeSend + MaybeSync + 'static,
        E: 'static,
    {
        self.set_inner(QueryKey::dynamic(key), Arc::new(value));
    }

    fn set_inner(&self, key: QueryKey, value: ErasedValue) {
        self.shared.dispatch(Event::MutateSet { key, value });
    }

    /// Mark every entry under `prefix` stale across types and resource families. Active entries
    /// refetch immediately; idle ones refetch on their next read.
    pub fn invalidate(&self, prefix: impl IntoKeyPrefix) {
        self.shared.dispatch(Event::Invalidate(Invalidation::Prefix(
            prefix.into_prefix(),
        )));
    }

    /// Request a revalidation for one key (deduplicated against in-flight
    /// requests).
    pub fn revalidate<K, T, E>(&self, key: K)
    where
        K: IntoQueryKey<T, E>,
        T: 'static,
        E: 'static,
    {
        self.revalidate_key(QueryKey::dynamic(key));
    }

    /// [`revalidate`](SwrClient::revalidate) for an already-built
    /// [`QueryKey`] — for adapters and callers that only hold the
    /// erased key. Safe without type parameters: revalidation never touches
    /// typed values.
    pub fn revalidate_key(&self, key: QueryKey) {
        self.shared.dispatch(Event::RevalidateRequested { key });
    }

    /// Feed an environment event (browser focus, connectivity, ...) from the
    /// host.
    pub fn broadcast(&self, ev: SwrEvent) {
        self.shared.dispatch(Event::Broadcast { ev });
    }

    /// The configured default options.
    #[must_use]
    pub fn default_options(&self) -> &QueryOptions {
        &self.shared.defaults
    }
}

/// Convert an immediate snapshot into the `fetch()` result. Stale data wins
/// over a stored error (stale-while-error); a truly empty `CacheOnly` hit is
/// a [`FetchError::Miss`].
fn ready_result<T, E>(snapshot: Snapshot) -> Result<Arc<T>, FetchError<E>>
where
    T: MaybeSend + MaybeSync + 'static,
    E: MaybeSend + MaybeSync + 'static,
{
    if let Some(value) = snapshot.data {
        return Ok(downcast_value(value));
    }
    if let Some(error) = snapshot.error {
        return Err(FetchError::Fetch(downcast_value(error)));
    }
    Err(FetchError::Miss)
}
