//! [ureq] fetchers for swr.
//!
//! ureq is blocking; exchanges run on dedicated worker threads. Admission and
//! the result channel use Tokio's runtime-independent sync primitives, so no
//! Tokio runtime is required. Each fetcher and its clones share a limit of 32
//! concurrent exchanges by default. Separate fetchers have separate limits.
//! Queued futures do not start threads until polled and admitted.
//!
//! Dropping a fetch future cancels waiting for admission or a result, not an
//! already started blocking exchange. The worker holds the permit throughout
//! the exchange, even if the caller cancels or the exchange unwinds. Applications
//! must configure HTTP timeouts on their supplied [`ureq::Agent`]; this adapter
//! does not replace the Agent or override its configuration. The limit bounds
//! exchanges, not OS thread teardown, queued futures or memory. Prefer `swr-reqwest` for
//! high-fanout servers needing transport-level cancellation.
//!
//! ```no_run
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! use swr::ReadPolicy;
//! use swr_ureq::JsonFetcher;
//!
//! #[derive(serde::Deserialize)]
//! struct User { name: String }
//!
//! let users: JsonFetcher<(&str, u64), User> = JsonFetcher::get(
//!     ureq::Agent::new_with_defaults(),
//!     |(_, id)| format!("https://api.example.com/users/{id}"),
//! );
//! let client = swr::client();
//! let user = client.fetch(("user", 1u64), users, ReadPolicy::StaleWhileRevalidate)
//!     .await.unwrap();
//! println!("{}", user.name);
//! # }
//! ```

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use swr_core::Fetcher;
use tokio::sync::Semaphore;

type Exchange<K, T> = dyn Fn(&ureq::Agent, K) -> Result<T, ureq::Error> + Send + Sync;
type Worker = Box<dyn FnOnce() + Send + 'static>;

/// A cloneable fetcher for blocking [ureq] exchanges.
///
/// Clones share the Agent's connection pool and worker admission limit. Worker
/// startup failures and abnormal exits return [`ureq::Error::Io`]. The panic
/// hook still runs for a panicking exchange, but the waiting future does not
/// panic. With the default Agent, 4xx/5xx responses return
/// [`ureq::Error::StatusCode`]; JSON decode failures return [`ureq::Error::Json`].
/// [`Self::get`] uses ureq's default 10 MiB JSON body limit. Custom exchanges
/// control their own body limits, status handling, and decoding.
pub struct JsonFetcher<K, T> {
    agent: ureq::Agent,
    exchange: Arc<Exchange<K, T>>,
    admission: Arc<Semaphore>,
}

impl<K, T> JsonFetcher<K, T> {
    /// Run up to 32 blocking ureq exchanges concurrently by default.
    pub fn new(
        agent: ureq::Agent,
        exchange: impl Fn(&ureq::Agent, K) -> Result<T, ureq::Error> + Send + Sync + 'static,
    ) -> Self {
        Self {
            agent,
            exchange: Arc::new(exchange),
            admission: Arc::new(Semaphore::new(32)),
        }
    }

    /// Set this fetcher's concurrent exchange limit before cloning it.
    ///
    /// Clones made afterwards share this limit; existing clones retain their
    /// previous admission group. Values above [`Semaphore::MAX_PERMITS`] are
    /// capped at that implementation limit. This does not limit queued futures.
    pub fn with_max_concurrency(mut self, limit: NonZeroUsize) -> Self {
        self.admission = Arc::new(Semaphore::new(limit.get().min(Semaphore::MAX_PERMITS)));
        self
    }

    /// `GET url(key)`, decoding JSON with ureq's default 10 MiB body limit.
    ///
    /// The supplied Agent controls redirects, status errors, and timeouts.
    pub fn get(agent: ureq::Agent, url: impl Fn(K) -> String + Send + Sync + 'static) -> Self
    where
        T: DeserializeOwned,
    {
        Self::new(agent, move |agent, key| {
            agent.get(url(key)).call()?.body_mut().read_json::<T>()
        })
    }
}

// Cloning must not require K: Clone or T: Clone.
impl<K, T> Clone for JsonFetcher<K, T> {
    fn clone(&self) -> Self {
        Self {
            agent: self.agent.clone(),
            exchange: Arc::clone(&self.exchange),
            admission: Arc::clone(&self.admission),
        }
    }
}

async fn run_exchange<K: Send + 'static, T: Send + 'static>(
    agent: ureq::Agent,
    exchange: Arc<Exchange<K, T>>,
    admission: Arc<Semaphore>,
    key: K,
    spawn: impl FnOnce(Worker) -> io::Result<()>,
) -> Result<T, ureq::Error> {
    let permit = admission.acquire_owned().await.map_err(|error| {
        ureq::Error::Io(io::Error::other(format!(
            "swr-ureq admission closed: {error}"
        )))
    })?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    spawn(Box::new(move || {
        // Only the worker owns the permit: cancelling rx must not admit another
        // exchange while this one is still using blocking resources.
        let _permit = permit;
        let _ = tx.send(exchange(&agent, key));
    }))
    .map_err(ureq::Error::Io)?;
    rx.await
        .map_err(|_| ureq::Error::Io(io::Error::other("swr-ureq worker exited without replying")))?
}

impl<K, T> Fetcher<K, T, ureq::Error> for JsonFetcher<K, T>
where
    K: Send + 'static,
    T: Send + 'static,
{
    type Future = Pin<Box<dyn Future<Output = Result<T, ureq::Error>> + Send + 'static>>;

    fn fetch(&self, key: K) -> Self::Future {
        Box::pin(run_exchange(
            self.agent.clone(),
            Arc::clone(&self.exchange),
            Arc::clone(&self.admission),
            key,
            |worker| {
                std::thread::Builder::new()
                    .name("swr-ureq".to_owned())
                    .spawn(worker)
                    .map(|_| ())
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn startup_failure_releases_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let result = run_exchange(
            ureq::Agent::new_with_defaults(),
            Arc::new(|_, ()| Ok(())),
            Arc::clone(&admission),
            (),
            |_| Err(io::Error::other("injected thread startup failure")),
        )
        .await;
        assert!(matches!(result, Err(ureq::Error::Io(_))));
        assert_eq!(admission.available_permits(), 1);
    }

    #[test]
    fn clones_share_default_admission() {
        let fetcher = JsonFetcher::new(ureq::Agent::new_with_defaults(), |_, ()| Ok(()));
        assert_eq!(fetcher.admission.available_permits(), 32);
        assert!(Arc::ptr_eq(&fetcher.admission, &fetcher.clone().admission));
    }
}
