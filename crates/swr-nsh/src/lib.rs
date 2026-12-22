//! Bind SWR queries to [Native Shell](https://nsh.dev) signals in Rust.
//!
//! Create one [`client()`] in a shared NSH owner. Its queries follow the signals
//! read in their subscription closures. Disposing a child drops its subscriptions
//! without interrupting other subscribers or clearing the parent's cache.
//!
//! ```no_run
//! use nsh_core::prelude::*;
//! use swr_nsh::{Client, Query};
//!
//! fn unread(cache: Client, account: ReadSignal<Option<u64>>) -> Query<u32, String> {
//!     cache.query(move |client| {
//!         let id = account.get()?; // signed out: no subscription
//!         Some(client.subscribe(
//!             ("unread", id),
//!             |_: (&'static str, u64)| async { Ok::<_, String>(4_u32) },
//!             Default::default(),
//!         ))
//!     })
//! }
//! ```
//!
//! Read `query.state().get()` inside a binding. The outer `None` means no
//! active subscription. A snapshot can contain both cached data and a refresh
//! error. Ordinary loaders run outside NSH, even in the browser. Create an
//! [`owner_fetcher`] in the shared owner for NSH's network stack or signals.

use std::sync::Arc;

use nsh_core::prelude::{
    ReadSignal, Signal, SignalEquals, Stored, effect, signal_with, spawn, stored,
};
use swr_core::{
    MaybeSend, MaybeSync, Observer, QueryHandle, QueryState, Resource, RevalidateOutcome,
    Revalidator, SwrClient, SwrClientBuilder,
};

mod loader;
pub use loader::owner_fetcher;

/// A shared cache scoped to the owner that created it. Copies refer to the
/// same cache. Pass it to children directly or with NSH's `provide_context`.
#[derive(Clone, Copy)]
pub struct Client {
    inner: ReadSignal<Option<SwrClient>>,
}

/// Create a cache in an NSH component or store, without starting a runtime.
///
/// Uses NSH's current Tokio runtime on native and the browser event loop on
/// wasm32. Neither installs focus, visibility or connectivity listeners.
/// Use [`Client::from`] if the application already owns an [`SwrClient`].
pub fn client() -> Client {
    client_with(SwrClient::builder())
}

/// Like [`client()`], but with application-supplied cache options, including
/// the policy for cancelling requests when their last consumer leaves.
pub fn client_with(builder: SwrClientBuilder) -> Client {
    let inner = signal_with(None, SignalEquals::Never);
    // The synchronous component body may not have a current Tokio handle.
    // Keep the same first-poll readiness contract on both platforms.
    spawn(async move {
        #[cfg(not(target_arch = "wasm32"))]
        let runtime = swr_runtime_tokio::TokioRuntime::current();
        #[cfg(target_arch = "wasm32")]
        let runtime = swr_runtime_web::WebRuntime::new();
        inner.set(Some(builder.build(Arc::new(runtime))));
    });
    Client {
        inner: inner.read_only(),
    }
}

impl From<SwrClient> for Client {
    /// Retain an existing client in the current owner. It is ready immediately.
    fn from(client: SwrClient) -> Self {
        Self {
            inner: signal_with(Some(client), SignalEquals::Never).read_only(),
        }
    }
}

impl Client {
    /// Get a clone of the underlying cache for writes, invalidation, or reads.
    /// Tracks readiness in bindings. Returns `None` until the first engine task
    /// runs, or after the owning scope has been disposed.
    pub fn get(&self) -> Option<SwrClient> {
        self.inner.try_get().flatten()
    }

    /// Subscribe once the client is ready, tracking signals read by `subscribe`.
    /// Return `None` to clear the snapshot and stop watching, e.g. on logout.
    ///
    /// Use the supplied client for `subscribe`, `subscribe_eq`, or a typed
    /// resource's `subscribe`. Read key inputs here, not in the async loader.
    /// NSH disposes the previous effect's task before binding the next key.
    pub fn query<T, E>(
        self,
        subscribe: impl Fn(&SwrClient) -> Option<QueryHandle<T, E>> + 'static,
    ) -> Query<T, E>
    where
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
    {
        let query = Query::empty();
        effect(move || {
            query.bind(self.get().as_ref().and_then(&subscribe));
        });
        query
    }
}

/// A reactive subscription. Like an NSH signal, this is a `Copy` handle, not
/// the owner of the task. Dropping a copy does not unsubscribe; disposing the
/// NSH scope does. The value and error types need not implement `Clone` or `Eq`.
pub struct Query<T: 'static, E: 'static> {
    state: Signal<Option<QueryState<T, E>>>,
    refresh: Stored<Option<Revalidator>>,
}

impl<T, E> Copy for Query<T, E> {}

impl<T, E> Clone for Query<T, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: MaybeSend + MaybeSync + 'static, E: MaybeSend + MaybeSync + 'static> Query<T, E> {
    fn empty() -> Self {
        Self {
            state: signal_with(None, SignalEquals::Never),
            refresh: stored(None),
        }
    }

    /// Watch an existing subscription in the current NSH owner. The first
    /// snapshot is available synchronously. Keep the originating `SwrClient`
    /// alive: a handle only holds a weak reference to it.
    pub fn from_handle(handle: QueryHandle<T, E>) -> Self {
        let query = Self::empty();
        query.bind(Some(handle));
        query
    }

    fn bind(self, handle: Option<QueryHandle<T, E>>) {
        self.refresh
            .replace(handle.as_ref().map(QueryHandle::revalidator));
        self.state.set(handle.as_ref().map(QueryHandle::snapshot));
        if let Some(mut handle) = handle {
            // The watcher belongs to this run of the effect, not the cache.
            spawn(async move {
                while handle.changed().await.is_ok() {
                    self.state.set(Some(handle.snapshot()));
                }
                self.refresh.replace(None);
                self.state.set(None);
            });
        }
    }

    /// Latest snapshot, or `None` before subscription, while disabled, or
    /// after the underlying client closes. Read this signal inside a binding.
    pub fn state(&self) -> ReadSignal<Option<QueryState<T, E>>> {
        self.state.read_only()
    }

    /// Refresh the current key. Inactive or disposed queries return
    /// [`RevalidateOutcome::NoEntry`] without starting a request.
    pub fn revalidate(&self) -> RevalidateOutcome {
        match self.refresh.try_with(|r| r.clone()).flatten() {
            Some(refresh) => refresh.revalidate(),
            None => RevalidateOutcome::NoEntry,
        }
    }
}

/// Mirror a typed, read-only observer without granting refresh capability.
/// The current NSH owner holds the subscription; keep the source client alive.
pub fn observe<Q: Resource>(
    mut observer: Observer<Q>,
) -> ReadSignal<QueryState<Q::Data, Q::ReadError>> {
    let state = signal_with(observer.snapshot(), SignalEquals::Never);
    spawn(async move {
        while observer.changed().await.is_ok() {
            state.set(observer.snapshot());
        }
    });
    state.read_only()
}
