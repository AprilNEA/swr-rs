//! Independent gpui-pre adapter for swr (tested with gpui-pre 0.3.4).
//!
//! This crate imports the `gpui-pre` package as `gpui`. Its GPUI types are
//! distinct from the official `gpui` package used by `swr-gpui`; the shared
//! [`SwrClient`] and cache live in `swr-core`. Application startup belongs to
//! the application (see the `status` example using `gpui-pre-platform`).
//!
//! Two pieces:
//!
//! - [`GpuiRuntime`]: the [`swr_core::Runtime`] on GPUI's own executors — no
//!   tokio required. Fetches and timers run on the [`BackgroundExecutor`];
//!   time comes from the executor's clock, so `advance_clock` drives
//!   staleness, GC, and refresh deterministically under `#[gpui::test]`.
//! - [`Query`]: binds a [`QueryHandle`] to GPUI. An [`Entity`] holds the
//!   latest [`QueryState`]; a foreground watcher task keeps it fresh and
//!   calls `cx.notify()` when applying a snapshot, so views observe a query
//!   like any other entity ([`gpui::App::observe`]) and read it lock-free
//!   during render. Watch updates and GPUI notifications may coalesce:
//!   intermediate states can be skipped, but the entity converges to the
//!   latest snapshot once the executors are polled.
//!
//! ```no_run
//! use gpui::{Context, Window, div, prelude::*};
//! use swr_core::{QueryOptions, SwrClient};
//! use swr_gpui_pre::Query;
//!
//! #[derive(Debug, PartialEq)]
//! struct Status;
//! type ApiError = String;
//! async fn fetch_status(_: (&'static str,)) -> Result<Status, ApiError> {
//!     Ok(Status)
//! }
//!
//! struct StatusView { query: Query<Status, ApiError>, _client: SwrClient }
//!
//! impl StatusView {
//!     fn new(client: SwrClient, cx: &mut Context<Self>) -> Self {
//!         let handle = client.subscribe_eq(("status",), fetch_status, QueryOptions::default());
//!         let query = Query::from_handle(handle, cx);
//!         cx.observe(query.state(), |_, _, cx| cx.notify()).detach();
//!         Self { query, _client: client }
//!     }
//! }
//!
//! impl Render for StatusView {
//!     fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
//!         let state = self.query.read(cx);
//!         div().child(match &state.data {
//!             Some(status) => format!("{status:?}"),
//!             None if state.is_loading => "loading...".to_string(),
//!             None => "no data".to_string(),
//!         })
//!     }
//! }
//! ```

use std::sync::Arc;

use gpui::{App, AppContext as _, BackgroundExecutor, Entity, Task};
use swr_core::{
    Instant, MaybeSend, MaybeSync, QueryHandle, QueryKey, QueryState, RevalidateOutcome,
    Revalidator, Runtime, RuntimeFuture, SwrClient,
};

/// [`Runtime`] backed by GPUI's [`BackgroundExecutor`].
///
/// Time goes through the executor's clock, so `BackgroundExecutor::advance_clock`
/// (available with GPUI's `test-support` feature) moves staleness, GC, and
/// refresh timers in tests.
#[derive(Clone)]
pub struct GpuiRuntime {
    executor: BackgroundExecutor,
}

impl GpuiRuntime {
    /// Capture the app's background executor.
    pub fn new(cx: &App) -> Self {
        Self {
            executor: cx.background_executor().clone(),
        }
    }
}

impl From<BackgroundExecutor> for GpuiRuntime {
    fn from(executor: BackgroundExecutor) -> Self {
        Self { executor }
    }
}

impl Runtime for GpuiRuntime {
    fn now(&self) -> Instant {
        self.executor.now()
    }

    fn spawn(&self, fut: RuntimeFuture) {
        // GPUI tasks cancel on drop; swr's fetches and timers are detached
        // by contract.
        self.executor.spawn(fut).detach();
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        let executor = self.executor.clone();
        Box::pin(async move {
            let delay = at.saturating_duration_since(executor.now());
            executor.timer(delay).await;
        })
    }
}

/// Build an [`SwrClient`] on GPUI's background executor.
pub fn client(cx: &App) -> SwrClient {
    SwrClient::new(Arc::new(GpuiRuntime::new(cx)))
}

/// A query bound to GPUI.
///
/// The latest [`QueryState`] lives in an [`Entity`]; a foreground watcher
/// task applies the latest available snapshot and calls `cx.notify()`, so any view can
/// `cx.observe(query.state(), ...)` and read the state during render.
/// Intermediate watch updates and GPUI notifications may coalesce; this is
/// a latest-state bridge, not a lossless event stream.
///
/// Dropping the `Query` cancels the watcher, which drops the underlying
/// [`QueryHandle`] and unsubscribes (the entry then follows normal GC).
/// Keeping a clone of [`Self::state`] does not keep the subscription alive;
/// that entity retains its last applied snapshot without further updates.
/// Pending reads continue by default. Opt into
/// [`swr_core::CancellationPolicy::CancelWhenUnused`] on the client to cancel
/// a pending read after its last consumer unsubscribes.
#[must_use = "dropping the query cancels its watcher and unsubscribes from the query"]
pub struct Query<T: 'static, E: 'static> {
    state: Entity<QueryState<T, E>>,
    revalidator: Revalidator,
    _watcher: Task<()>,
}

impl<T, E> Query<T, E>
where
    T: MaybeSend + MaybeSync + 'static,
    E: MaybeSend + MaybeSync + 'static,
{
    /// Bind a subscription or observer to GPUI. The handle determines which
    /// cache receives refresh requests. Keep a clone of the originating
    /// [`SwrClient`] alive in the view or application; this query does not own it.
    pub fn from_handle(handle: QueryHandle<T, E>, cx: &mut App) -> Self {
        let revalidator = handle.revalidator();
        let state = cx.new(|_| handle.snapshot());
        let weak_state = state.downgrade();
        let watcher = cx.spawn(async move |cx| {
            let mut handle = handle;
            // Closed only happens once the entry is gone; a live subscription
            // pins it (GC skips subscribed entries), so ending is correct.
            while handle.changed().await.is_ok() {
                let snapshot = handle.snapshot();
                let updated = weak_state.update(cx, |state, cx| {
                    *state = snapshot;
                    cx.notify();
                });
                if updated.is_err() {
                    break; // state entity released
                }
            }
        });
        Self {
            state,
            revalidator,
            _watcher: watcher,
        }
    }

    /// The entity holding the latest state — observe it like any entity.
    pub fn state(&self) -> &Entity<QueryState<T, E>> {
        &self.state
    }

    /// Read the current state (lock-free; render-path safe).
    pub fn read<'a>(&self, cx: &'a App) -> &'a QueryState<T, E> {
        self.state.read(cx)
    }

    /// Request a revalidation (deduplicated against in-flight requests).
    pub fn revalidate(&self) -> RevalidateOutcome {
        self.revalidator.revalidate()
    }

    /// The observed key.
    pub fn key(&self) -> &QueryKey {
        self.revalidator.key()
    }
}
