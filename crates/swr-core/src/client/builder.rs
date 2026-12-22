//! Client-wide defaults and retention policy, fixed at construction.

use std::sync::Arc;

use parking_lot::Mutex;

use super::{Shared, SwrClient};
use crate::machine::Inner;
use crate::{QueryOptions, Runtime};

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

/// Builder for [`SwrClient`], overriding the global default [`QueryOptions`].
#[must_use = "call build to create a client with these options"]
#[derive(Debug, Default)]
pub struct SwrClientBuilder {
    defaults: QueryOptions,
    cancellation_policy: CancellationPolicy,
    max_idle_entries: Option<usize>,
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

    /// Keep at most `max` idle entries, evicting the least recently used first.
    /// The default is unbounded. Zero drops entries as soon as they become idle.
    /// This includes entries with infinite `gc_time`, but never subscriptions,
    /// waiting callers, active reads or writes. This is not a byte limit.
    /// `peek` and invalidation do not update idle recency.
    pub fn max_idle_entries(mut self, max: usize) -> Self {
        self.max_idle_entries = Some(max);
        self
    }

    /// Build the client on the given runtime.
    pub fn build(self, runtime: Arc<dyn Runtime>) -> SwrClient {
        SwrClient {
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner::configured(
                    self.defaults.clone(),
                    self.cancellation_policy,
                    self.max_idle_entries,
                )),
                runtime,
                defaults: self.defaults,
            }),
        }
    }
}
