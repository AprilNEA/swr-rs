# Migrating from 0.2 to 0.3

Change `swr = "0.2.1"` to `swr = "0.3.0"`. Update any direct `swr-*`
dependencies at the same time. Cargo can resolve both minor versions, but
clients, handles and traits from different versions are different types.
Check `cargo tree -d` if a downstream adapter rejects the client's type.
The core and no-default-features facade still target Rust 1.85. The optional
NSH, GPUI pre-release and official GPUI adapters still require Rust 1.97,
1.98 and 1.100 respectively. Both GPUI adapters use `Query::from_handle`.

## Handle interrupted reads

**Source change:** exhaustive matches on `FetchError<E>` need a new arm.
Previously a task discarded by an executor could leave every waiter attached
to a request that would never complete. There is no loader error `E` in this
case. `fetch` now distinguishes interruption from an ordinary error:

```rust
use swr::FetchError;

fn action<E>(error: &FetchError<E>) -> &'static str {
    match error {
        FetchError::Fetch(_) => "apply the application's error policy",
        FetchError::Miss => "choose a network read policy if appropriate",
        FetchError::NoFetcher => "register a loader",
        FetchError::Interrupted => "check the executor before retrying",
    }
}
```

An interrupted current request clears `is_validating` and leaves the entry
stale. It does not manufacture a `QueryState::error`, remove cached data or
restart the request. A later successful write can still satisfy a waiting
reader. Create a new client on a live runtime after executor shutdown. Merely
switching the caller's runtime does not rebind the old client.

This covers dropped tasks (including before first poll) and unwinding, not
process aborts, a stalled executor, or a loader that never resolves. Supply
transport deadlines. `KeepRunning` still detaches reads from the caller;
`CancelWhenUnused` still cancels unused demand without publishing an error.
A retry whose next deadline cannot be represented returns the last loader
error rather than panicking.

## Check polling and equality assumptions

- `Some(Duration::ZERO)` now means **no polling for that subscriber**. Use
  a positive interval for recurring work. Repeatedly adding a passive or
  slower subscriber no longer postpones someone else's refresh. Changing the
  shortest interval uses the current [polling anchor](queries.md#polling).
- `fetch_eq` and `subscribe_eq` compare outside the cache lock. Writes and
  invalidations during equality win over the old response. If the comparator
  changes mid-comparison the commit may use a new `Arc` even for equal data.
  Equality remains synchronous; keep it cheap and avoid recursive loading.

## Bound HTTP work explicitly

- `swr-reqwest` keeps the existing `JsonFetcher` and `reqwest::Error` API.
  `error_for_status` rejects 4xx and 5xx, not every non-2xx response. For a
  body limit use `fetcher.with_body_limit(max_bytes)` and handle
  `BoundedJsonError` instead. This is a different error type and hence a
  different dynamic cache namespace. The limit applies to collected bytes,
  not to the size of the deserialized object. The original fetcher is not
  capped by this opt-in setting. Configure request timeouts separately.
- `swr-ureq` now admits up to **32 concurrent exchanges per fetcher and its
  clones** by default. Set `with_max_concurrency` before cloning. Reuse the
  configured fetcher; constructing one per request defeats a shared limit.
  A running blocking exchange holds its slot even after the caller cancels.
  Set timeouts on the supplied `ureq::Agent`; pending callers can queue and
  the adapter cannot forcibly stop a thread. Worker startup failures and
  abnormal worker exits now return `ureq::Error::Io` instead of panicking
  in the waiting future.
