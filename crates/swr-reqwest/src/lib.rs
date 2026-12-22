//! [reqwest] fetchers for swr.
//!
//! A [`Fetcher`](swr_core::Fetcher) is just a closure, so reqwest works with
//! swr out of the box — this crate only removes the boilerplate: a cloneable
//! [`JsonFetcher`] maps a cache key to an HTTP request and decodes the JSON
//! response, with [`reqwest::Error`] as the query error type. Status checking
//! via [`error_for_status`](reqwest::Response::error_for_status) rejects only
//! 4xx/5xx. Redirects follow the supplied client's policy; a 302 with valid
//! JSON can succeed when redirects are disabled.
//!
//! ```no_run
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! use swr::ReadPolicy;
//! use swr_reqwest::JsonFetcher;
//!
//! #[derive(serde::Deserialize)]
//! struct User {
//!     name: String,
//! }
//!
//! let http = reqwest::Client::new();
//! let users: JsonFetcher<(&str, u64), User> =
//!     JsonFetcher::get(http, |(_, id)| format!("https://api.example.com/users/{id}"));
//!
//! let client = swr::client();
//! let user = client
//!     .fetch(("user", 1u64), users.clone(), ReadPolicy::StaleWhileRevalidate)
//!     .await
//!     .unwrap();
//! println!("{}", user.name);
//! # }
//! ```

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use swr_core::Fetcher;

type BuildRequest<K> = dyn Fn(&reqwest::Client, K) -> reqwest::RequestBuilder + Send + Sync;

/// A cloneable fetcher: build an HTTP request from the cache key, send it via
/// a shared [`reqwest::Client`], and decode the JSON response into `T`.
///
/// Clones share the underlying client and request builder, so one instance
/// can serve every `fetch`/`subscribe` call for an endpoint.
pub struct JsonFetcher<K, T> {
    http: reqwest::Client,
    build: Arc<BuildRequest<K>>,
    _output: PhantomData<fn() -> T>,
}

impl<K, T> JsonFetcher<K, T> {
    /// `GET url(key)`, decoding the JSON response into `T`.
    pub fn get(http: reqwest::Client, url: impl Fn(K) -> String + Send + Sync + 'static) -> Self {
        Self::request(http, move |client, key| client.get(url(key)))
    }

    /// Full control: build any request from the key — method, query
    /// parameters, headers, body.
    ///
    /// The response is still decoded as JSON after
    /// [`error_for_status`](reqwest::Response::error_for_status).
    pub fn request(
        http: reqwest::Client,
        build: impl Fn(&reqwest::Client, K) -> reqwest::RequestBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            http,
            build: Arc::new(build),
            _output: PhantomData,
        }
    }

    /// Consume this fetcher to create a cloneable, bounded JSON fetcher.
    ///
    /// Exactly `max_bytes` body bytes are allowed (zero is valid). Each chunk
    /// is checked before appending; `Content-Length` is not trusted. The count
    /// applies to bytes returned by reqwest, after client-enabled decompression.
    /// A chunk may already be allocated by the transport before rejection;
    /// this is not a total memory or decoded-value size limit.
    ///
    /// Dropping the future stops pending network reads. JSON decoding is
    /// synchronous after collection and cannot be interrupted mid-decode.
    /// Configure a timeout on the HTTP client for stalled responses.
    ///
    /// ```no_run
    /// use swr_reqwest::JsonFetcher;
    /// let json: JsonFetcher<u64, String> = JsonFetcher::get(
    ///     reqwest::Client::new(), |id| format!("https://example.com/{id}"));
    /// let bounded = json.with_body_limit(64 * 1024);
    /// let shared = bounded.clone(); // No Clone bound on the key or output.
    /// # let _ = shared;
    /// ```
    pub fn with_body_limit(self, max_bytes: usize) -> BoundedJsonFetcher<K, T> {
        BoundedJsonFetcher {
            inner: self,
            max_bytes,
        }
    }
}

// Manual impl: cloning must not require `K: Clone` or `T: Clone`.
impl<K, T> Clone for JsonFetcher<K, T> {
    fn clone(&self) -> Self {
        Self {
            http: self.http.clone(),
            build: Arc::clone(&self.build),
            _output: PhantomData,
        }
    }
}

impl<K, T> Fetcher<K, T, reqwest::Error> for JsonFetcher<K, T>
where
    K: 'static,
    T: DeserializeOwned + Send + Sync + 'static,
{
    type Future = Pin<Box<dyn Future<Output = Result<T, reqwest::Error>> + Send + 'static>>;

    fn fetch(&self, key: K) -> Self::Future {
        let request = (self.build)(&self.http, key);
        Box::pin(async move {
            let response = request.send().await?.error_for_status()?;
            response.json::<T>().await
        })
    }
}

/// A JSON fetcher with an inclusive limit on collected response body bytes.
///
/// Construct with [`JsonFetcher::with_body_limit`]. It preserves the original
/// request builder and 4xx/5xx status semantics, but uses [`BoundedJsonError`].
pub struct BoundedJsonFetcher<K, T> {
    inner: JsonFetcher<K, T>,
    max_bytes: usize,
}

impl<K, T> Clone for BoundedJsonFetcher<K, T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            max_bytes: self.max_bytes,
        }
    }
}

/// An error from a bounded JSON request. Underlying errors remain available
/// through [`std::error::Error::source`]; exceeding the limit has no source.
#[derive(Debug)]
pub enum BoundedJsonError {
    /// Request, status (4xx/5xx), timeout, or body transport failure.
    Http(reqwest::Error),
    /// A complete, within-limit body was not valid JSON for the output type.
    Decode(serde_json::Error),
    /// The next received chunk would exceed the inclusive body byte limit.
    BodyTooLarge {
        /// Configured maximum number of collected body bytes.
        max_bytes: usize,
    },
}

impl std::fmt::Display for BoundedJsonError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(error) => write!(f, "HTTP request failed: {error}"),
            Self::Decode(error) => write!(f, "JSON decoding failed: {error}"),
            Self::BodyTooLarge { max_bytes } => {
                write!(f, "response body exceeds {max_bytes} bytes")
            }
        }
    }
}

impl std::error::Error for BoundedJsonError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Http(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::BodyTooLarge { .. } => None,
        }
    }
}

impl<K, T> Fetcher<K, T, BoundedJsonError> for BoundedJsonFetcher<K, T>
where
    K: 'static,
    T: DeserializeOwned + Send + Sync + 'static,
{
    type Future = Pin<Box<dyn Future<Output = Result<T, BoundedJsonError>> + Send + 'static>>;

    fn fetch(&self, key: K) -> Self::Future {
        let request = (self.inner.build)(&self.inner.http, key);
        let max_bytes = self.max_bytes;
        Box::pin(async move {
            let mut response = request
                .send()
                .await
                .map_err(BoundedJsonError::Http)?
                .error_for_status()
                .map_err(BoundedJsonError::Http)?;
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(BoundedJsonError::Http)? {
                if chunk.len() > max_bytes - body.len() {
                    return Err(BoundedJsonError::BodyTooLarge { max_bytes });
                }
                body.extend_from_slice(&chunk);
            }
            serde_json::from_slice(&body).map_err(BoundedJsonError::Decode)
        })
    }
}
