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
| `swr-gpui 0.1.2` | `gpui` / `swr::gpui` | `gpui 0.2.2` | `^0.2.2` |
| `swr-gpui-pre 0.1.0` | `gpui-pre` / `swr::gpui_pre` | `gpui-pre 0.3.4` | `^0.3.4` |

The bindings are deliberately independent. Cache state, deduplication, refresh,
and GC remain in `swr-core`; its existing `Runtime` owns clock/spawn/timers.
Neither binding starts a platform application or adds another runtime layer.
Their normal GPUI dependencies disable default features. Applications choose
platform features; tests explicitly enable `test-support`.

Pin the application backend exactly and commit its lockfile. For the official
registry route:

```toml
[dependencies]
swr = { version = "0.1.2", default-features = false, features = ["gpui"] }
gpui = "=0.2.2"
```

Use `swr::gpui::client(cx)` and `gpui::Application::new()`. For the pre route:

```toml
[dependencies]
swr = { version = "0.1.2", default-features = false, features = ["gpui-pre"] }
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
