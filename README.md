# swr-rs

UI-agnostic stale-while-revalidate async cache for Rust, aligned with the
semantics of [SWR](https://swr.vercel.app) and TanStack Query. The core is a
headless `SwrClient` over a pure synchronous state machine (sans-io); async
runtimes and UI frameworks plug in as thin layers.

## Crates

- `swr` — the batteries-included entry point: re-exports the full `swr-core`
  API and picks the default runtime per platform (`swr::client()`). The
  runtimes and integrations below are also available through its feature
  flags: `tokio` + `web` (default), `reqwest`, `ureq`, `gpui`, `gpui-pre` — e.g. a GPUI
  app uses `swr = { default-features = false, features = ["gpui"] }` and
  `swr::gpui::client(cx)`, without requiring a tokio runtime.
- `swr-core` — state machine, cache, and the public client API. Compiles on
  native and `wasm32-unknown-unknown`.
- `swr-runtime-tokio` — tokio `Runtime` implementation for native targets.
- `swr-reqwest` — reqwest fetchers: `JsonFetcher` maps cache keys to HTTP
  requests with JSON decoding (`reqwest::Error` as the query error type).
- `swr-ureq` — the same for the blocking ureq client, bridged onto
  per-request worker threads (runtime-agnostic; `ureq::Error` as the query
  error type). This worker-thread + oneshot bridge is the general answer for
  any blocking fetcher — `Runtime` deliberately has no
  `spawn_blocking`, which would tie the core to tokio.
- `swr-gpui` — [GPUI](https://crates.io/crates/gpui) adapter: `GpuiRuntime`
  runs fetches/timers on GPUI's executors (no tokio needed; virtual-clock
  test support via `advance_clock`), and `Query` bridges watch changes into
  an entity that views observe and read lock-free during render. See
  `crates/swr-gpui/examples/status.rs`.
- `swr-gpui-pre` — independent binding for [gpui-pre](https://crates.io/crates/gpui-pre).
  The same `GpuiRuntime`, `client(cx)`, and `Query` API shape, but with
  gpui-pre contexts and entities. See `crates/swr-gpui-pre/examples/status.rs`.
- `swr-runtime-web` — browser `Runtime` (`spawn_local` + `setTimeout` timers)
  plus a reference-counted focus/online event source (`WebEventSource::attach`
  forwards `focus`/`visibilitychange`/`online` to `SwrClient::broadcast`).
  wasm32-only; an empty crate on native targets.

## Usage

### Typed resources

If several call sites share a query, define its key, data and read error once.
Implement `RemoteResource` only for resources that can load themselves.

```rust
use swr::{CacheWrite, IntoSegments, ReadPolicy, RemoteResource, Resource};

#[derive(Clone)]
struct UserName { tenant: u64, id: u64 }

impl Resource for UserName {
    type Data = String;
    type ReadError = std::io::Error;

    fn segments(&self) -> impl IntoSegments {
        ("user", self.tenant, self.id)
    }
}

impl RemoteResource for UserName {
    async fn load(self) -> Result<String, Self::ReadError> {
        Ok(format!("user-{}", self.id))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let client = swr::client();
    let user = client.resource(UserName { tenant: 3, id: 1 });
    let name = user.fetch(ReadPolicy::StaleWhileRevalidate).await.unwrap();
    let view = user.observe(Default::default());
    assert_eq!(view.snapshot().data.as_ref(), Some(&name));

    // The command returns a revision. Only the name goes into the cache.
    let revision = user.mutate(Some("renaming…".to_owned()), async {
        Ok::<_, &'static str>((42u64, CacheWrite::Replace("April".to_owned())))
    }).await.unwrap();
    assert_eq!(revision, 42);
    assert_eq!(user.peek().unwrap().data.unwrap().as_str(), "April");
}
```

Run `cargo run -p swr --example quickstart`. The resource type separates
families even when data, errors and segments match. Include every dynamic
input (tenant, account, locale, filters) in `segments` or use separate clients.
Migrating a raw key to a resource starts a **distinct** cache entry.

| Operation | Contract |
|---|---|
| `user.peek()` | Synchronous snapshot, no registration, I/O or GC touch. `None` means no entry. |
| `user.observe(opts)` | Read-only `Observer<UserName>`. No explicit refresh; subscription options may trigger automatic refresh if a loader exists. |
| `user.subscribe(opts)` | Remote resources only. Registers the resource loader and returns a `QueryHandle` with `revalidate()`. Keep the handle alive to stay subscribed. |
| `user.invalidate()` | Only this resource and parameter set. Active entries with a loader refetch; idle entries stay stale. |
| `client.invalidate_family::<UserName>()` | All parameter sets of this resource type in this client. |
| `client.invalidate("user")` | Raw segment prefix across resource families **and** dynamic keys. Signed and unsigned segments are distinct. |

### Consistency

Only the latest write **started** for an entry can commit or roll back. An
async write starts on first poll. A later `set` also supersedes a pending
mutation. Superseded commands still return their own results to their callers.
While writes overlap, refresh waits for the last outstanding writer to finish.

`Binding::mutate` accepts an optional optimistic value. On success, return a
receipt plus `CacheWrite::Replace(data)`, `KeepCommitted` or `Invalidate`.
Failure or cancellation removes the overlay without putting a command error
in the query's read-error slot. Optimistic values are visible to observers and
stale-while-revalidate reads, but never satisfy `EnsureFresh`.

`QueryOptions::stale_time` is a freshness window, not SWR's `dedupingInterval`.
Concurrent reads share the same flight. Periodic and explicit refreshes can
run within the freshness window.

### Dynamic keys

Strings, tuples, custom `IntoQueryKey` implementations and per-call fetchers
remain available. The client binds dynamic keys to the actual `(T, E)` types.
Normal reads and subscriptions replace the loader. A `CacheOnly` hit may
register the first loader but never replaces one; use `client.peek` for a
side-effect-free inspection.

```rust
use swr::ReadPolicy;

#[tokio::main]
async fn main() {
    let client = swr::client();

    let user = client
        .fetch(
            ("user", 1u64),
            |(_, id): (&str, u64)| async move { load_user(id).await },
            ReadPolicy::StaleWhileRevalidate,
        )
        .await
        .unwrap();
    println!("{user}");
}

async fn load_user(id: u64) -> Result<String, String> {
    Ok(format!("user-{id}"))
}
```

To supply your own [`Runtime`] (clock/spawn/timers), depend on `swr-core`
plus a runtime crate directly and use `SwrClient::builder()`.

Fetchers are plain closures, so any HTTP client works inline. For reqwest
(feature `reqwest`) and ureq (feature `ureq`, same shape), the integrations
remove the boilerplate:

```rust
use swr::reqwest::JsonFetcher;

let users: JsonFetcher<(&str, u64), User> =
    JsonFetcher::get(http, |(_, id)| format!("https://api.example.com/users/{id}"));
let user = client.fetch(("user", 1u64), users.clone(), ReadPolicy::StaleWhileRevalidate).await?;
```

A fuller walkthrough (caching, background refresh, optimistic mutation, prefix
invalidation) is in `crates/swr-runtime-tokio/examples/bff.rs`:

```sh
cargo run -p swr-runtime-tokio --example bff
```

## Choosing a GPUI distribution

| Adapter | Facade feature / module | Tested registry backend | Library requirement |
|---|---|---|---|
| `swr-gpui 0.1.3` | `gpui` / `swr::gpui` | `gpui 0.2.2` | `^0.2.2` |
| `swr-gpui-pre 0.1.1` | `gpui-pre` / `swr::gpui_pre` | `gpui-pre 0.3.4` | `^0.3.4` |

The bindings are deliberately independent. Cache state, deduplication, refresh,
and GC remain in `swr-core`; its existing `Runtime` owns clock/spawn/timers.
Neither binding starts a platform application or adds another runtime layer.
Their normal GPUI dependencies disable default features. Applications choose
platform features; tests explicitly enable `test-support`.

Use `Query::from_handle(handle, cx)` in either adapter. The watcher and
`handle.revalidator()` refer to the same client and key. The compatibility
constructor `Query::new(&client, handle, cx)` now ignores its client argument.

Pin the application backend exactly and commit its lockfile. For the official
registry route:

```toml
[dependencies]
swr = { version = "0.1.3", default-features = false, features = ["gpui"] }
gpui = "=0.2.2"
```

Use `swr::gpui::client(cx)` and `gpui::Application::new()`. For the pre route:

```toml
[dependencies]
swr = { version = "0.1.3", default-features = false, features = ["gpui-pre"] }
gpui = { package = "gpui-pre", version = "=0.3.4", default-features = false }
gpui_platform = { package = "gpui-pre-platform", version = "=0.3.4", features = ["font-kit", "wayland", "x11"] }
```

Use `swr::gpui_pre::client(cx)` and `gpui_platform::application()`. Direct
adapter dependencies work too; replace `swr` with the adapter and `swr-core`.
The pre platform crate is only an adapter **dev-dependency**, for the example.

Cargo package identity includes name, version, and source. Renaming `gpui-pre`
to the Rust import `gpui` does not make it official GPUI. Their `App`, `Entity`,
`Task`, and `Context` types are not interchangeable. The facade features are
additive and never change each other's module meaning; enabling both does not
bridge those types. Both features build together on Linux with the registry
versions above, including an isolated consumer of the packaged crates. This
does not promise that two native platform event loops can share an application
or that every platform/backend feature combination links. Normal dependency
closures for each adapter contain only
its selected backend; `swr-core` and the no-GUI facade contain neither.

### Application-owned Git pins

An application can replace the official registry package at its **root**:

```toml
[patch.crates-io]
gpui = { git = "https://github.com/zed-industries/zed", rev = "<verified-full-revision>", version = "=0.2.2" }
```

This is a template, not a compatibility promise. The Git package's declared
version must satisfy `^0.2.2` (and the application's exact pin), and its APIs
must still match this adapter. Update the application lockfile and inspect
`cargo tree -i gpui` to verify the patch was selected. Patch all application
dependencies to a consistent source: a registry `Entity<T>` and a Git
`Entity<T>` are distinct even if both packages report `0.2.2`.
The explicit patch version also disambiguates repositories containing multiple
packages named `gpui` (for example, upstream's `0.0.0` test fixture).

This patch targets package `gpui`, **not** package `gpui-pre`. Upstream Zed does
not publish a Git package named `gpui-pre`; it cannot directly replace that
registry package. A snapshot may keep version `0.2.2` while changing APIs,
platform startup, features, or compiler requirements. A Git application may
need `gpui_platform` and other Zed crates from the same revision. No Zed Git
revision is baked into either published adapter; arbitrary snapshots are not
supported. The registry versions above are the supported baseline.

As a limited Git compatibility check, the `swr-gpui` library and a minimal
consumer built on Linux/Rust 1.98.1 with
[`zed@69164008341295ad481bb11c0334a712ca8c23e3`](https://github.com/zed-industries/zed/commit/69164008341295ad481bb11c0334a712ca8c23e3)
using the root patch above (`version = "=0.2.2"`, defaults disabled). This did
not validate that revision's native startup or adapter test suite; its startup
API differs from registry `gpui 0.2.2`. Revalidate an application's exact Git
graph rather than treating the package version as an API guarantee.

### Rust and platforms

Core and the no-GUI facade pass `cargo +1.85.0 check --locked -p swr-core -p swr
--no-default-features --lib` and retain their Rust 1.85 declaration. GPUI adapters
have a separate, conservative Rust **1.98** support floor (validated on 1.98.1);
enabling either facade GPUI feature raises the application requirement too.
This is not a claim that 1.98 is the earliest compiler that could build upstream
GPUI, which does not declare an MSRV. Locked transitive dependencies and native
platform toolchains are part of compatibility. New compatible dependency
releases can raise their own requirements; applications should keep a tested
lockfile.

The adapters target native GPUI; they do not add browser support. CI checks
Linux and macOS. Linux builds need `gcc g++ clang libfontconfig-dev
libwayland-dev libxkbcommon-x11-dev libx11-xcb-dev libssl-dev libzstd-dev
pkg-config` (Debian/Ubuntu package names). Tests use GPUI's virtual clock and
need no display server. Examples need a working native graphical session.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p swr-gpui -p swr-gpui-pre --test gpui
cargo check -p swr --no-default-features
cargo check -p swr --no-default-features --features gpui
cargo check -p swr --no-default-features --features gpui-pre
cargo check -p swr --no-default-features --features gpui,gpui-pre
bash .github/scripts/check-packages.sh
cargo check -p swr-core -p swr-runtime-web --target wasm32-unknown-unknown

# wasm smoke tests; needs wasm-bindgen-cli matching the locked
# wasm-bindgen version, plus Node for smoke.rs / a browser for browser.rs
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  cargo test -p swr-runtime-web --target wasm32-unknown-unknown --test smoke
```

On macOS without Xcode's optional Metal Toolchain, run the adapter tests
separately with runtime shader compilation. The feature belongs to a different
dependency in each binding:

```sh
cargo test --locked -p swr-gpui --test gpui --features gpui/runtime_shaders
cargo test --locked -p swr-gpui-pre --test gpui --features gpui_platform/runtime_shaders
```
