//! Domain-typed entry points. All operations reuse the dynamic API's cache,
//! watch channels, flight deduplication, write arbitration and GC.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use super::SwrClient;
use super::mutation::MutationGuard;
use crate::fetcher;
use crate::machine::{Event, Invalidation, MutationResult};
use crate::{
    CacheWrite, FetchError, IntoSegments, MaybeSend, MaybeSync, MutateOptions, Observer,
    QueryHandle, QueryKey, QueryOptions, QueryState, ReadPolicy, RevalidateOutcome,
};

/// One family of cache entries, with fixed value and read-error types.
/// Different resource types never share entries, even with identical segments.
/// Include every dynamic input affecting the result (tenant, locale, filters,
/// etc.) in [`segments`](Self::segments), or use separate clients.
///
/// ```
/// use swr_core::{IntoSegments, ReadPolicy, RemoteResource, Resource, SwrClient};
/// #[derive(Clone)]
/// struct UserName { tenant: u64, id: u64 }
/// impl Resource for UserName {
///     type Data = String;
///     type ReadError = ();
///     fn segments(&self) -> impl IntoSegments { ("name", self.tenant, self.id) }
/// }
/// impl RemoteResource for UserName {
///     async fn load(self) -> Result<String, ()> { Ok(format!("user-{}", self.id)) }
/// }
/// async fn show(client: &SwrClient) {
///     let name = client.resource(UserName { tenant: 2, id: 7 });
///     name.set("April".to_owned());
///     let value = name.fetch(ReadPolicy::EnsureFresh).await.unwrap();
///     assert_eq!(value.as_str(), "April");
/// }
/// ```
///
/// Local-only resources have no active loading operations:
/// ```compile_fail,E0599
/// use swr_core::{Binding, Resource};
/// fn bad<Q: Resource>(entry: Binding<'_, Q>) {
///     let _handle = entry.subscribe(Default::default());
/// }
/// ```
pub trait Resource: 'static {
    /// The data exposed by reads and subscriptions.
    type Data: MaybeSend + MaybeSync + 'static;
    /// The error exposed by reads and subscriptions, not by write commands.
    type ReadError: MaybeSend + MaybeSync + 'static;
    /// Ordered parameters for a single entry in this family.
    fn segments(&self) -> impl IntoSegments;
}

/// A resource that can fetch its own data. The cache stores a clone to use
/// on refresh, so capture a [`WeakSwrClient`](crate::WeakSwrClient) rather
/// than a strong client for dependent queries.
pub trait RemoteResource: Resource + Clone + MaybeSend + MaybeSync {
    /// Load one value. Native futures must be `Send`; wasm futures need not be.
    fn load(
        self,
    ) -> impl Future<Output = Result<Self::Data, Self::ReadError>> + MaybeSend + 'static;
}

/// A resource bound to a particular cache and parameter set. Construct with
/// [`SwrClient::resource`]. Binding does not create a cache entry or start I/O.
#[must_use = "binding a resource alone does not read or populate the cache"]
pub struct Binding<'a, Q: Resource> {
    client: &'a SwrClient,
    resource: Q,
    key: QueryKey,
    // The cached TypeId was computed for exactly Q, not a subtype of Q.
    invariant: PhantomData<fn(Q) -> Q>,
}

impl SwrClient {
    /// Bind a resource once, computing its parameter segments and namespace.
    pub fn resource<Q: Resource>(&self, resource: Q) -> Binding<'_, Q> {
        Binding {
            client: self,
            key: QueryKey::resource(&resource),
            resource,
            invariant: PhantomData,
        }
    }

    /// Invalidate every entry of `Q` in this client, across all parameters.
    /// Use [`Binding::invalidate`] to affect only one entry.
    pub fn invalidate_family<Q: Resource>(&self) {
        self.shared.dispatch(Event::Invalidate(Invalidation::Family(
            QueryKey::family::<Q>(),
        )));
    }
}

impl<Q: Resource> Binding<'_, Q> {
    /// Inspect the current state without causing I/O or changing the GC deadline.
    pub fn peek(&self) -> Option<QueryState<Q::Data, Q::ReadError>> {
        self.client.peek_inner(&self.key)
    }

    /// Replace the committed value, superseding all earlier writes.
    ///
    /// ```compile_fail,E0308
    /// use swr_core::{Binding, Resource};
    /// fn bad<Q: Resource<Data = String>>(entry: Binding<'_, Q>) { entry.set(7u64); }
    /// ```
    pub fn set(&self, data: Q::Data) {
        self.client.set_inner(self.key.clone(), Arc::new(data));
    }

    /// Watch without supplying a loader or exposing an explicit refresh method.
    /// The subscription still participates in automatic refresh if a loader is
    /// already registered. Use [`peek`](Self::peek) when no I/O is required.
    ///
    /// ```compile_fail,E0599
    /// use swr_core::{Binding, Resource};
    /// fn bad<Q: Resource>(entry: Binding<'_, Q>) {
    ///     entry.observe(Default::default()).revalidate();
    /// }
    /// ```
    /// ```compile_fail,E0308
    /// use swr_core::{Binding, Observer, Resource};
    /// fn bad<A: Resource, B: Resource<Data=A::Data, ReadError=A::ReadError>>(entry: Binding<'_, A>) {
    ///     let _: Observer<B> = entry.observe(Default::default());
    /// }
    /// ```
    pub fn observe(&self, opts: QueryOptions) -> Observer<Q> {
        Observer::new(
            self.client
                .subscribe_inner(self.key.clone(), None, opts, None),
        )
    }

    /// Mark only this entry stale. Active entries with a loader refetch.
    pub fn invalidate(&self) {
        self.client
            .shared
            .dispatch(Event::Invalidate(Invalidation::Exact(self.key.clone())));
    }

    /// Run a write command with an optional optimistic overlay. A success
    /// returns a receipt to the caller and a separate [`CacheWrite`] to the
    /// cache. Failure or cancellation removes the overlay without changing
    /// the read error. A superseded command only returns its own result.
    ///
    /// ```compile_fail,E0308
    /// use swr_core::{Binding, CacheWrite, Resource};
    /// async fn bad<Q: Resource<Data = String>>(entry: Binding<'_, Q>) {
    ///     let _ = entry.mutate(None, async { Ok::<_, ()>(((), CacheWrite::Replace(12u64))) }).await;
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Propagates the command's write error without publishing it as a read error.
    pub async fn mutate<R, W>(
        &self,
        optimistic: Option<Q::Data>,
        command: impl Future<Output = Result<(R, CacheWrite<Q::Data>), W>>,
    ) -> Result<R, W> {
        let guard = MutationGuard::begin(
            self.client,
            self.key.clone(),
            MutateOptions {
                optimistic,
                revalidate: false,
                ..MutateOptions::default()
            },
        );
        let (receipt, write) = command.await?;
        guard.finish(MutationResult::Write(match write {
            CacheWrite::Replace(value) => CacheWrite::Replace(Arc::new(value)),
            CacheWrite::KeepCommitted => CacheWrite::KeepCommitted,
            CacheWrite::Invalidate => CacheWrite::Invalidate,
        }));
        Ok(receipt)
    }
}

impl<Q: RemoteResource> Binding<'_, Q> {
    /// Refresh using the registered loader. Unlike [`Self::fetch`] or
    /// [`Self::subscribe`], this does not create an entry or install a loader.
    pub fn revalidate(&self) -> RevalidateOutcome {
        self.client.revalidate_key(self.key.clone())
    }

    /// Read using this resource's loader and the requested freshness policy.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`SwrClient::fetch`].
    pub async fn fetch(
        &self,
        policy: ReadPolicy,
    ) -> Result<Arc<Q::Data>, FetchError<Q::ReadError>> {
        self.client
            .fetch_inner(
                self.key.clone(),
                fetcher::erase(self.resource.clone(), Q::load),
                policy,
                None,
            )
            .await
    }

    /// Register this resource's loader and return a refresh-capable handle.
    ///
    /// ```compile_fail,E0061
    /// use swr_core::{Binding, RemoteResource};
    /// fn bad<Q: RemoteResource>(entry: Binding<'_, Q>) {
    ///     let _handle = entry.subscribe(Default::default(), || async { Ok::<_, ()>(1) });
    /// }
    /// ```
    /// ```compile_fail
    /// #![deny(unused_must_use)]
    /// use swr_core::{Binding, RemoteResource};
    /// fn bad<Q: RemoteResource>(entry: Binding<'_, Q>) { entry.subscribe(Default::default()); }
    /// ```
    pub fn subscribe(&self, opts: QueryOptions) -> QueryHandle<Q::Data, Q::ReadError> {
        self.client.subscribe_inner(
            self.key.clone(),
            Some(fetcher::erase(self.resource.clone(), Q::load)),
            opts,
            None,
        )
    }
}
