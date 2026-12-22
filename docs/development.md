# Development and testing

Run these commands from the repository root. The [CI workflow](../.github/workflows/ci.yml)
contains the full platform matrix.

## Core, runtimes, and HTTP

Run `cargo test --locked -p swr-core` for the complete core suite, including
doctests. To narrow the scope:

```sh
cargo test --locked -p swr-core --lib
cargo test --locked -p swr-core --test client
cargo test --locked -p swr-core --test cancellation
PROPTEST_CASES=1024 cargo test --locked -p swr-core
cargo test --locked -p swr-core --test polling
```

Keep tests that inspect private state or simulate forced eviction beside the
implementation in `src/`. Public behavior belongs in `tests/`: the `client`
target groups reads, subscriptions, mutations and retries, while `cancellation`
controls individual requests to test what happens when consumers leave.
`polling` uses a paused clock and checks progress under subscription churn.
The model compares public observations against reference behavior; the
state-machine properties also inject stale responses and interrupted tasks.
Use the two HTTP suites with loopback TCP enabled, not a live public endpoint.

The default `swr` dependency doesn't pull in a GUI. To test the workspace
without any UI adapters, exclude them explicitly:

```sh
cargo fmt --check
cargo test --locked --workspace --exclude swr-gpui --exclude swr-gpui-pre --exclude swr-nsh
cargo clippy --locked --workspace --exclude swr-gpui --exclude swr-gpui-pre --exclude swr-nsh --all-targets -- -D warnings
cargo check --locked -p swr --no-default-features
cargo check --locked -p swr --no-default-features --features reqwest,ureq
```

The core and the facade without default features target Rust 1.85. To check
that baseline with the repository lockfile:

```sh
cargo +1.85.0 check --locked -p swr-core -p swr --no-default-features --lib
```

## Browser

Use the `wasm32-unknown-unknown` target. The smoke test needs Node and a
`wasm-bindgen-test-runner` matching the locked `wasm-bindgen` version. The
browser suite uses `wasm-pack` and Chrome.

```sh
cargo check --locked -p swr-core -p swr-runtime-web -p swr --target wasm32-unknown-unknown
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  cargo test --locked -p swr-runtime-web --target wasm32-unknown-unknown --test smoke
wasm-pack test --headless --chrome crates/swr-runtime-web
```

The smoke suite uses a controlled clock to test waits beyond the signed
32-bit `setTimeout` limit, including 30-day GC and refresh intervals. It
also runs a short GC test on the real event loop.

`swr-runtime-web` has no native exports. To inspect the same API surface as
docs.rs, build its Wasm documentation alongside the all-features facade:

```sh
RUSTDOCFLAGS='-D warnings' cargo doc --locked --no-deps -p swr-runtime-web -p swr \
  --all-features --target wasm32-unknown-unknown
```

## Native Shell

The [NSH adapter](nsh.md) requires Rust 1.97 or newer. Its headless tests
run the NSH engine without a display server, JavaScript, or network requests.

```sh
cargo test --locked -p swr-nsh
cargo clippy --locked -p swr-nsh --all-targets -- -D warnings
cargo check --locked -p swr --no-default-features --features nsh
```

The [downstream Web fixture](../tests/nsh-web) actually imports `swr::nsh`.
Check it with just `nsh`, then run `web,nsh` in Chrome using the NSH 0.10.1
CLI, the `wasm32-unknown-unknown` Rust target, Clang, `llvm-ar` and Node 22+.
On Ubuntu, install `clang` and `llvm` for the generated host's C dependencies.
The generated NSH host pins `wasm-bindgen` 0.2.129 independently of this
workspace. Use a matching `wasm-bindgen-cli` on `PATH` or point
`NSH_WASM_BINDGEN` to that executable.

```sh
cargo check --manifest-path tests/nsh-web/Cargo.toml --no-default-features --target wasm32-unknown-unknown
node tests/nsh-web/run.mjs
```

Pass `--browser /path/to/chrome` to select a binary. The script starts a
temporary loopback HTTP server and runs `nsh test --target web`. The Rust
app uses NSH's real engine in all six scenarios. Four use the HTTP API. The
server holds old responses until the test releases them, and the last-unmount
test requires the server to observe the disconnect **before** closing the
app. Two use gated loaders to reproduce a same-key remount and cancellation
before a queued load starts. Platform tests skip the native Rust tests above;
run both suites.

## GPUI and the full workspace

The [official GPUI adapter](gpui.md) requires Rust 1.100 because `gpui-macros`
0.3.0 uses `str::trim_prefix`. The independent `swr-gpui-pre` adapter still
supports Rust 1.98. CI builds both with Rust 1.100.1. On Debian or
Ubuntu, install `gcc g++ clang libfontconfig-dev libwayland-dev libxkbcommon-x11-dev
libx11-xcb-dev libssl-dev libzstd-dev pkg-config`. Tests use a virtual clock
and need no display server. The examples require a graphical session.

```sh
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked -p swr-gpui -p swr-gpui-pre --test gpui
cargo check --locked -p swr --no-default-features --features gpui
cargo check --locked -p swr --no-default-features --features gpui-pre
cargo check --locked -p swr --no-default-features --features gpui,gpui-pre
```

On macOS without Xcode's optional Metal Toolchain, run the adapter tests
separately with runtime shader compilation:

```sh
cargo test --locked -p swr-gpui --test gpui --features gpui_platform/runtime_shaders
cargo test --locked -p swr-gpui-pre --test gpui --features gpui_platform/runtime_shaders
```

Both examples use `gpui_platform::application()` for startup. The official
adapter uses GPUI and `gpui_platform` 0.3.0; the pre-release adapter keeps
`gpui-pre` and `gpui-pre-platform` 0.3.4. Platform crates are dev dependencies
of the adapters, not runtime dependencies of their libraries. Applications
select their own platform features. No Linux `libc` pin is needed for the
official GPUI 0.3 dependency chain.

## Packaging

Run `bash .github/scripts/check-packages.sh` with `jq` and the native platform
toolchain installed. It checks all nine workspace package archives and builds and
runs an isolated consumer in nine feature combinations: no features,
`runtime`, `runtime,http`, `reqwest`, `ureq`, `nsh`, `gpui-pre`, `gpui`, and
`gpui,gpui-pre`. The two individual HTTP cases do not enable default runtimes.
The consumer's `runtime` and `http` features exercise the Tokio/Web runtime
and HTTP packages; they are fixture features, not `swr` feature names.
The script patches the extracted archives into the consumer to verify their
normalized manifests and shared types before publication. It does not publish
any packages.
