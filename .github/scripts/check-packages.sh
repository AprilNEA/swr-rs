#!/usr/bin/env bash
# Run from the repository root. Verify normalized package sources, not workspace
# path dependencies; root patches stand in for releases that are not published yet.
set -euo pipefail

metadata=$(cargo metadata --no-deps --format-version 1)
target=$(jq -r .target_directory <<< "$metadata")
version=$(jq -er '[.packages[].version] | unique | if length == 1 then .[0] else error("workspace versions differ") end' <<< "$metadata")
scratch=$(mktemp -d)
scratch=$(cd "$scratch" && pwd -P)
trap 'rm -rf "$scratch"' EXIT

cargo package --workspace --locked --allow-dirty --no-verify
mkdir -p "$scratch/consumer/src"
cat > "$scratch/consumer/Cargo.toml" <<TOML
[package]
name = "swr-package-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[features]
runtime = ["swr/default"]
http = ["swr/reqwest", "swr/ureq"]
reqwest = ["swr/reqwest"]
ureq = ["swr/ureq"]
gpui = ["swr/gpui", "dep:swr-gpui", "dep:official"]
gpui-pre = ["swr/gpui-pre", "dep:swr-gpui-pre", "dep:pre"]
nsh = ["swr/nsh", "dep:swr-nsh"]

[dependencies]
swr = { version = "=$version", default-features = false }
swr-core = "=$version"
swr-gpui = { version = "=$version", optional = true }
swr-gpui-pre = { version = "=$version", optional = true }
swr-nsh = { version = "=$version", optional = true }
official = { package = "gpui", version = "=0.3.0", default-features = false, optional = true }
pre = { package = "gpui-pre", version = "=0.3.4", default-features = false, optional = true }

[patch.crates-io]
TOML

while read -r name; do
    archive="$target/package/$name-$version.crate"
    tar -xzf "$archive" -C "$scratch"
    package="$scratch/$name-$version"
    test -f "$package/src/lib.rs"
    test -f "$package/README.md"
    test -f "$package/Cargo.lock"
    # The normalized manifest must stand alone after Cargo strips workspace paths.
    if grep -Eq 'workspace *=|path *= *"(\.\.|/)' "$package/Cargo.toml"; then
        echo "Unexpected workspace/path dependency in $name" >&2
        exit 1
    fi
    printf '%s = { path = "%s" }\n' "$name" "$package" >> "$scratch/consumer/Cargo.toml"
    echo "Verified package contents: $name $version"
done < <(jq -r '.packages[].name' <<< "$metadata")

cat > "$scratch/consumer/src/lib.rs" <<'RUST'
pub fn shared_client(client: swr::SwrClient) -> swr_core::SwrClient {
    client
}

pub fn refresh(handle: &swr::QueryHandle<u32, String>) -> swr_core::RevalidateOutcome {
    let state: swr_core::QueryState<_, _> = handle.snapshot();
    let _: (bool, bool) = (state.is_optimistic, state.is_mutating);
    handle.revalidate()
}

#[cfg(any(feature = "http", feature = "reqwest"))]
pub fn reqwest_fetcher(fetcher: swr::reqwest::JsonFetcher<u32, u32>) -> swr::reqwest::JsonFetcher<u32, u32> {
    use swr::reqwest::JsonFetcher;
    let cloned: JsonFetcher<u32, u32> = fetcher.clone();
    cloned
}

#[cfg(any(feature = "http", feature = "ureq"))]
pub fn ureq_fetcher(fetcher: swr::ureq::JsonFetcher<u32, u32>) -> swr::ureq::JsonFetcher<u32, u32> {
    use swr::ureq::JsonFetcher;
    let cloned: JsonFetcher<u32, u32> = fetcher.clone();
    cloned
}

#[cfg(feature = "nsh")]
pub fn native_shell(client: swr::SwrClient) -> swr_nsh::Client {
    let policy = swr::CancellationPolicy::CancelWhenUnused;
    let builder = swr_core::SwrClient::builder().cancellation_policy(policy);
    let _: swr_nsh::Client = swr::nsh::client_with(builder);
    swr::nsh::Client::from(client)
}
RUST

cat > "$scratch/consumer/src/main.rs" <<'RUST'
fn main() {
    // Keep the API exercise functions in the linked binary without starting a
    // native event loop. This catches linker failures that cargo check misses.
    #[cfg(any(feature = "http", feature = "reqwest"))]
    std::hint::black_box(swr_package_consumer::reqwest_fetcher as fn(swr::reqwest::JsonFetcher<u32, u32>) -> swr::reqwest::JsonFetcher<u32, u32>);
    #[cfg(any(feature = "http", feature = "ureq"))]
    std::hint::black_box(swr_package_consumer::ureq_fetcher as fn(swr::ureq::JsonFetcher<u32, u32>) -> swr::ureq::JsonFetcher<u32, u32>);
    #[cfg(feature = "gpui")]
    std::hint::black_box(swr_package_consumer::official as fn(&mut official::App) -> swr_core::SwrClient);
    #[cfg(feature = "gpui-pre")]
    std::hint::black_box(swr_package_consumer::pre as fn(&mut pre::App) -> swr_core::SwrClient);
    #[cfg(feature = "nsh")]
    std::hint::black_box(swr_package_consumer::native_shell as fn(swr::SwrClient) -> swr_nsh::Client);
    println!("Packaged consumer linked and ran");
}
RUST

# Compile the same public contract against each source/type identity. Using the
# facade and direct package types together catches a swapped facade re-export.
for backend in official pre; do
    if [[ "$backend" == official ]]; then
        feature=gpui; module=gpui; adapter=swr_gpui
    else
        feature=gpui-pre; module=gpui_pre; adapter=swr_gpui_pre
    fi
    cat >> "$scratch/consumer/src/lib.rs" <<RUST
#[cfg(feature = "$feature")]
pub fn $backend(cx: &mut $backend::App) -> swr_core::SwrClient {
    let runtime: $adapter::GpuiRuntime = swr::$module::GpuiRuntime::new(cx);
    let _ = swr_core::SwrClient::new(std::sync::Arc::new(runtime));
    let _: $adapter::GpuiRuntime = cx.background_executor().clone().into();
    let client = swr::$module::client(cx);
    let handle = client.subscribe_eq("consumer", |_| async { Ok::<u32, String>(7) }, Default::default());
    let query: $adapter::Query<u32, String> = swr::$module::Query::from_handle(handle, cx);
    let _: &$backend::Entity<swr_core::QueryState<u32, String>> = query.state();
    let _: &swr_core::QueryState<u32, String> = query.read(cx);
    let _: &swr_core::QueryKey = query.key();
    let _: swr::RevalidateOutcome = query.revalidate();
    client
}
RUST
done

manifest="$scratch/consumer/Cargo.toml"
export CARGO_TARGET_DIR="$target"
# A registry version with the same number must not mask an unused path patch.
require_package() {
    if ! grep -Fq "$1 v$version ($scratch/$1-$version)" <<< "$2"; then
        echo "Expected local archive for $1 $version" >&2
        exit 1
    fi
}

reject_dependency() {
    if grep -Eq "$1" <<< "$2"; then
        echo "Unexpected dependency matching $1" >&2
        exit 1
    fi
}

# Resolve without a consumer-side libc constraint, including on Linux.
for features in '' runtime runtime,http nsh gpui-pre gpui gpui,gpui-pre reqwest ureq; do
    tree=$(cargo tree --manifest-path "$manifest" --no-default-features --features "$features" --edges normal,build --prefix none)
    require_package swr "$tree"
    require_package swr-core "$tree"
    reject_dependency '^(zed-async-tar |xattr v0\.2\.)' "$tree"
    if [[ "$features" == runtime* ]]; then
        require_package swr-runtime-tokio "$tree"
    fi
    if [[ "$features" == *http* ]]; then
        require_package swr-reqwest "$tree"
        require_package swr-ureq "$tree"
    fi
    if [[ "$features" == reqwest ]]; then
        require_package swr-reqwest "$tree"
        reject_dependency '^(swr-ureq|ureq) v' "$tree"
    fi
    if [[ "$features" == ureq ]]; then
        require_package swr-ureq "$tree"
        reject_dependency '^(swr-reqwest|reqwest) v' "$tree"
    fi
    if [[ "$features" == reqwest || "$features" == ureq ]]; then
        # HTTP transports may depend on Tokio internally; they must not pull
        # in either facade runtime or unrelated UI adapters.
        reject_dependency '^swr-runtime-(tokio|web) v' "$tree"
        reject_dependency '^swr-(gpui|gpui-pre|nsh) v' "$tree"
    fi
    if [[ "$features" == nsh ]]; then
        require_package swr-nsh "$tree"
        grep -q '^nsh-core v' <<< "$tree"
        reject_dependency '^nsh-(engine|testing) v' "$tree"
    else
        reject_dependency '^nsh-' "$tree"
    fi
    if [[ "$features" != *gpui-pre* ]]; then
        reject_dependency '^gpui-pre(-[^ ]+)? v' "$tree"
    fi
    if [[ "$features" != gpui && "$features" != gpui,gpui-pre ]]; then
        reject_dependency '^gpui v' "$tree"
    fi
    if [[ "$features" == gpui || "$features" == gpui,gpui-pre ]]; then
        require_package swr-gpui "$tree"
        grep -q '^gpui v0\.3\.0' <<< "$tree"
    fi
    if [[ "$features" == *gpui-pre* ]]; then
        require_package swr-gpui-pre "$tree"
        grep -q '^gpui-pre v0\.3\.4' <<< "$tree"
    fi
    reject_dependency '^(gpui-pre-platform|gpui_platform) v' "$tree"
    cargo run --manifest-path "$manifest" --no-default-features --features "$features"
    echo "Verified extracted consumer and dependency closure: ${features:-no-GUI}"
done

web_tree=$(cargo tree --manifest-path "$manifest" --features runtime,nsh --target wasm32-unknown-unknown --edges normal,build --prefix none)
require_package swr-runtime-web "$web_tree"
reject_dependency '^(swr-runtime-tokio|gpui|gpui-pre) v' "$web_tree"
echo 'Verified packaged Web runtime and NSH dependencies'

# An ambiguous package name also fails this check if two core versions resolve.
core_tree=$(cargo tree --manifest-path "$manifest" -p swr-core --edges normal,build --prefix none)
reject_dependency '^(gpui|nsh)(-[^ ]+)? v' "$core_tree"
echo 'Verified swr-core closure: no GPUI or NSH'
