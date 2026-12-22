//! Stale-while-revalidate async cache for Rust.
//!
//! This is the batteries-included entry point: the whole [`swr_core`] public
//! API re-exported, with runtimes and integrations behind feature flags:
//!
//! | Feature | Default | Provides |
//! |---|---|---|
//! | `tokio` | yes | `TokioRuntime` on native targets; `client()` / `default_runtime()` |
//! | `web` | yes | `WebRuntime` + `WebEventSource` on wasm32; `client()` / `default_runtime()` |
//! | `reqwest` | no | reqwest fetchers as `swr::reqwest` (native targets) |
//! | `ureq` | no | ureq fetchers as `swr::ureq` (native targets) |
//! | `gpui` | no | official GPUI adapter as `swr::gpui` (native targets) |
//! | `gpui-pre` | no | independent gpui-pre adapter as `swr::gpui_pre` (native targets) |
//! | `nsh` | no | Native Shell signals and owner-scoped loaders as `swr::nsh` (native and browser) |
//!
//! A GPUI app that brings no tokio disables the defaults:
//!
//! ```toml
//! swr = { version = "0.4.1", default-features = false, features = ["gpui"] }
//! ```
//!
//! and builds its client with `swr::gpui::client(cx)`. To supply your own
//! [`Runtime`], depend on `swr-core` directly instead.
//!
//! Official GPUI 0.3 requires Rust 1.100 or later. For `gpui-pre 0.3.4`
//! (Rust 1.98 or later), select `gpui-pre` and use `swr::gpui_pre::client(cx)`.
//! The adapters expose the same API shape, but their GPUI entities and contexts
//! are distinct types. Neither feature changes the other's meaning.
//!
//! To limit idle retention without capping active reads or subscriptions:
//!
//! ```
//! # #[cfg(all(feature = "tokio", not(target_arch = "wasm32")))]
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! use swr::{CacheStats, SwrClient};
//!
//! let client = SwrClient::builder()
//!     .max_idle_entries(1)
//!     .build(swr::default_runtime());
//! client.set::<_, u32, ()>("first", 1);
//! client.set::<_, u32, ()>("second", 2);
//! let stats: CacheStats = client.stats();
//! assert_eq!((stats.idle_entries, stats.evictions), (1, 1));
//! assert!(client.peek::<_, u32, ()>("first").is_none());
//! # }
//! # #[cfg(not(all(feature = "tokio", not(target_arch = "wasm32"))))]
//! # fn main() {}
//! ```
//!
//! In a native Tokio application:
//!
//! ```
//! # #[cfg(all(feature = "tokio", not(target_arch = "wasm32")))]
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! use swr::ReadPolicy;
//!
//! let client = swr::client();
//! let greeting = client
//!     .fetch(
//!         ("greeting", 1u64),
//!         |(_, id): (&str, u64)| async move { Ok::<String, String>(format!("hello #{id}")) },
//!         ReadPolicy::StaleWhileRevalidate,
//!     )
//!     .await
//!     .unwrap();
//! assert_eq!(greeting.as_str(), "hello #1");
//! # }
//! # #[cfg(not(all(feature = "tokio", not(target_arch = "wasm32"))))]
//! # fn main() {}
//! ```
//!
//! In a browser application, enable `web` (included in the defaults) and run
//! this async code on the browser event loop, not a Tokio runtime. Keep the
//! client and event source alive for the application's lifetime; dropping the
//! event source detaches focus and reconnect listeners. HTTP integrations above
//! are native-only; browser loaders can use the browser's Fetch API instead.
//!
//! ```no_run
//! # #[cfg(all(feature = "web", target_arch = "wasm32"))]
//! # async fn browser_example() {
//! use swr::{ReadPolicy, WebEventSource};
//!
//! let client = swr::client();
//! let events = WebEventSource::attach(&client);
//! let greeting = client
//!     .fetch(
//!         ("greeting", 1u64),
//!         |(_, id): (&str, u64)| async move { Ok::<String, String>(format!("hello #{id}")) },
//!         ReadPolicy::StaleWhileRevalidate,
//!     )
//!     .await
//!     .unwrap();
//! assert_eq!(greeting.as_str(), "hello #1");
//! // Store both in application state after the initial load.
//! let application_state = (client, events);
//! # let _ = application_state;
//! # }
//! # fn main() {}
//! ```

#[cfg(any(
    all(feature = "tokio", not(target_arch = "wasm32")),
    all(feature = "web", target_arch = "wasm32")
))]
use std::sync::Arc;

pub use swr_core::{
    Binding, BoxedFuture, CacheStats, CacheWrite, CancellationPolicy, Closed, ErasedValue,
    FetchError, Fetcher, Instant, IntoKeyPrefix, IntoQueryKey, IntoSegment, IntoSegments,
    MaybeSend, MaybeSync, MutateOptions, Observer, QueryHandle, QueryKey, QueryOptions, QueryState,
    ReadPolicy, RemoteResource, Resource, Retry, RetryPolicy, RevalidateOutcome, Revalidator,
    Runtime, RuntimeFuture, Segment, Snapshot, SwrClient, SwrClientBuilder, SwrEvent,
    WeakSwrClient,
};

#[cfg(all(feature = "tokio", not(target_arch = "wasm32")))]
pub use swr_runtime_tokio::TokioRuntime;
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub use swr_runtime_web::{WebEventSource, WebRuntime};

/// reqwest fetchers: `JsonFetcher` maps cache keys to HTTP requests with JSON
/// decoding (`reqwest::Error` as the query error type).
#[cfg(all(feature = "reqwest", not(target_arch = "wasm32")))]
pub use swr_reqwest as reqwest;

/// ureq fetchers: blocking HTTP exchanges bridged onto per-request worker
/// threads (`ureq::Error` as the query error type).
#[cfg(all(feature = "ureq", not(target_arch = "wasm32")))]
pub use swr_ureq as ureq;

/// GPUI adapter: `GpuiRuntime` runs fetches and timers on GPUI's executors,
/// and `Query` bridges watch changes into entity notifications. Build clients
/// with `swr::gpui::client(cx)`.
#[cfg(all(feature = "gpui", not(target_arch = "wasm32")))]
pub use swr_gpui as gpui;

/// Independent gpui-pre adapter with the same API shape as `swr::gpui`.
/// Build clients with `swr::gpui_pre::client(cx)` using a gpui-pre context;
/// official GPUI contexts and entities are not interchangeable with these.
#[cfg(all(feature = "gpui-pre", not(target_arch = "wasm32")))]
pub use swr_gpui_pre as gpui_pre;

/// Native Shell adapter. Create the shared client with `swr::nsh::client()`
/// in an NSH owner, not `swr::client()` in a synchronous component body.
#[cfg(feature = "nsh")]
pub use swr_nsh as nsh;

/// The default [`Runtime`] for this platform: `TokioRuntime` on native
/// targets, `WebRuntime` on wasm32. Pass it to [`SwrClientBuilder::build`]
/// when combining custom [`QueryOptions`] defaults with the platform runtime.
///
/// # Panics
///
/// On native targets, panics when called outside a tokio runtime context.
#[cfg(any(
    all(feature = "tokio", not(target_arch = "wasm32")),
    all(feature = "web", target_arch = "wasm32")
))]
pub fn default_runtime() -> Arc<dyn Runtime> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Arc::new(TokioRuntime::current())
    }
    #[cfg(target_arch = "wasm32")]
    {
        Arc::new(WebRuntime::new())
    }
}

/// Create an [`SwrClient`] with default options on the platform's default
/// runtime (see [`default_runtime`]).
///
/// On `wasm32`, pair it with `WebEventSource::attach` to revalidate on
/// browser focus/online events. In a GPUI app, use `swr::gpui::client(cx)`
/// instead.
///
/// # Panics
///
/// On native targets, panics when called outside a tokio runtime context.
#[cfg(any(
    all(feature = "tokio", not(target_arch = "wasm32")),
    all(feature = "web", target_arch = "wasm32")
))]
pub fn client() -> SwrClient {
    SwrClient::new(default_runtime())
}

#[cfg(all(test, feature = "tokio", not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    /// The facade wires the platform runtime into a working client.
    #[tokio::test(start_paused = true)]
    async fn client_runs_on_the_default_runtime() {
        let client = client();
        let fetcher = |key: &'static str| async move { Ok::<String, String>(key.to_uppercase()) };

        let value = client
            .fetch("swr", fetcher, ReadPolicy::StaleWhileRevalidate)
            .await
            .expect("first load");
        assert_eq!(value.as_str(), "SWR");

        let handle =
            client.subscribe::<_, String, String, _>("swr", fetcher, QueryOptions::default());
        assert_eq!(handle.snapshot().data.expect("cached").as_str(), "SWR");
    }

    /// Custom defaults compose with the platform runtime via the builder.
    #[tokio::test(start_paused = true)]
    async fn builder_composes_with_default_runtime() {
        let client = SwrClient::builder()
            .default_options(QueryOptions {
                stale_time: std::time::Duration::from_secs(60),
                ..QueryOptions::default()
            })
            .build(default_runtime());
        client.set::<_, u32, String>("k", 5);
        let cached = client
            .fetch(
                "k",
                |_key: &'static str| std::future::ready(Ok::<u32, String>(0)),
                ReadPolicy::EnsureFresh,
            )
            .await
            .expect("fresh local write served from cache");
        assert_eq!(*cached, 5);
    }
}
