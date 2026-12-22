# swr-rs

`swr` is a **stale-while-revalidate cache for async Rust**. Read cached data
immediately, refresh it in the background, and notify subscribers when the
result arrives. Concurrent reads of the same key share one request.

[crates.io](https://crates.io/crates/swr) · [API docs](https://docs.rs/swr) · [Examples](#examples)

## Quick start

Upgrading from 0.3? See the [0.4 migration guide](https://github.com/AprilNEA/swr-rs/blob/master/docs/migration-0.4.md)
for idle lifetimes, optional capacity and statistics. See the [0.3 migration guide](https://github.com/AprilNEA/swr-rs/blob/master/docs/migration-0.3.md)
for interrupted reads, polling and HTTP limits. From 0.1.x, start with the
[0.2 migration guide](https://github.com/AprilNEA/swr-rs/blob/master/docs/migration-0.2.md).

For a native Tokio app, add these dependencies to `Cargo.toml`. To test a
local checkout instead, replace the `swr` line with
`swr = { path = "../swr-rs/crates/swr" }` and adjust the path to your checkout.

```toml
[dependencies]
swr = "0.4.0"
tokio = { version = "1", features = ["macros", "rt"] }
```

Save this as `src/main.rs` and run `cargo run`. The inbox shows **3** unread
messages from the cache, then **4** when the background request finishes.

```rust
use std::io;
use swr::ReadPolicy::StaleWhileRevalidate;

async fn load_unread(_: &'static str) -> io::Result<u32> {
    Ok(4) // Stand-in for a request to the server.
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = swr::client();
    let key = "inbox:unread";

    client.set::<_, u32, io::Error>(key, 3);
    client.invalidate(key); // Mark the count stale without removing it.

    let cached = client.fetch(key, load_unread, StaleWhileRevalidate).await?;
    println!("cached: {cached}");

    let mut inbox = client.subscribe(key, load_unread, Default::default());
    while inbox.snapshot().is_validating {
        inbox.changed().await?;
    }
    let latest = inbox.snapshot();
    if let Some(error) = latest.error {
        eprintln!("refresh failed: {error}");
    } else if let Some(count) = latest.data {
        println!("refreshed: {count}");
    }
    Ok(())
}
```

With `StaleWhileRevalidate`, an empty cache waits for the first result, a
fresh hit skips the request, and a stale hit returns immediately and starts a
refresh. The default two-second freshness window is not a polling interval.

## Read once or follow changes

Use `fetch` for a single value. `EnsureFresh` skips optimistic values but can
return a committed value inside its freshness window. `CacheOnly` never starts
a request.

Use `subscribe` to follow a key. Read `handle.snapshot()` immediately, then
read it again after each `handle.changed().await`. If a refresh fails, the
snapshot can contain **both the previous data and the error**. Dropping the
handle unsubscribes. Reads finish by default; opt into
[cancellation](https://github.com/AprilNEA/swr-rs/blob/master/docs/queries.md#cancel-unused-reads)
to drop a pending read when its last consumer leaves.

Share one `SwrClient` across callers that should share data. Clones use the
same cache. Include every input that changes the result in the key, such as
`("inbox", account_id)`. For a query used in several places, define its key,
value and error types once with a [typed resource](https://github.com/AprilNEA/swr-rs/blob/master/docs/queries.md).

Idle entries share a GC alarm per client. To cap retained idle keys, use
`SwrClient::builder().max_idle_entries(512).build(swr::default_runtime())`.
Active work does not count against that limit. `client.stats()` reports live
counts, coalesced requests, capacity evictions and time-based expirations.
See [idle retention](https://github.com/AprilNEA/swr-rs/blob/master/docs/queries.md#bound-and-observe-idle-entries).

## Examples

Run these from the repository root:

| Example | What it shows |
| --- | --- |
| [`cargo run -p swr-runtime-tokio --example bff`](https://github.com/AprilNEA/swr-rs/blob/master/crates/swr-runtime-tokio/examples/bff.rs) | Count upstream calls, watch a refresh, and invalidate a group of keys. |
| [`cargo run -p swr --example quickstart`](https://github.com/AprilNEA/swr-rs/blob/master/crates/swr/examples/quickstart.rs) | Load a typed resource, show an optimistic edit, and commit the server's reply. |

## Runtimes and integrations

No UI framework or HTTP client is required. `swr::client()` uses the current
Tokio runtime on native targets and the browser event loop on `wasm32`.

- **Browser:** keep `WebEventSource::attach(&client)` alive to revalidate on focus and reconnect.
- **HTTP:** pass an async function or use the optional [`reqwest`](https://docs.rs/swr-reqwest) and [`ureq`](https://docs.rs/swr-ureq) JSON fetchers on native targets.
- **[GPUI](https://github.com/AprilNEA/swr-rs/blob/master/docs/gpui.md):** the optional `gpui` and `gpui-pre` adapters run on GPUI's executors and expose query state as an entity.
- **[Native Shell (NSH)](https://github.com/AprilNEA/swr-rs/blob/master/docs/nsh.md):** `nsh` exposes `swr::nsh` for Rust components on native and Web. It binds queries to signals, unsubscribes on unmount, and can run loaders in a shared NSH owner.
- **Other runtimes:** implement `Runtime` from [`swr-core`](https://docs.rs/swr-core) to supply a clock, tasks, and timers.

[Development and testing](https://github.com/AprilNEA/swr-rs/blob/master/docs/development.md) · Licensed under [MIT](https://github.com/AprilNEA/swr-rs/blob/master/LICENSE-MIT) or [Apache-2.0](https://github.com/AprilNEA/swr-rs/blob/master/LICENSE-APACHE).
