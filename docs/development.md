# Development and testing

Run these commands from the repository root. The [CI workflow](../.github/workflows/ci.yml)
contains the full platform matrix.

## Core, runtimes, and HTTP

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

## Native Shell

The [NSH adapter](nsh.md) requires Rust 1.97 or newer. Its headless tests
run the NSH engine without a display server, JavaScript, or network requests.

```sh
cargo test --locked -p swr-nsh
cargo clippy --locked -p swr-nsh --all-targets -- -D warnings
cargo check --locked -p swr --no-default-features --features nsh
```

## GPUI and the full workspace

The [GPUI adapters](gpui.md) require Rust 1.98 (CI uses 1.98.1). On Debian or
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
cargo test --locked -p swr-gpui --test gpui --features gpui/runtime_shaders
cargo test --locked -p swr-gpui-pre --test gpui --features gpui_platform/runtime_shaders
```

## Packaging

Run `bash .github/scripts/check-packages.sh` with `jq` and the native platform
toolchain installed. It checks the package archives and builds an isolated
consumer without UI adapters, with each adapter separately, and with both
GPUI adapters together.
