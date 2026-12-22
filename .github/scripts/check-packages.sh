#!/usr/bin/env bash
# Run from the repository root. Verify normalized package sources, not workspace
# path dependencies; root patches stand in for releases that are not published yet.
set -euo pipefail

metadata=$(cargo metadata --no-deps --format-version 1)
target=$(jq -r .target_directory <<< "$metadata")
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

cargo package --allow-dirty --no-verify -p swr-core -p swr-gpui -p swr-gpui-pre -p swr-nsh -p swr
mkdir -p "$scratch/consumer/src"
cat > "$scratch/consumer/Cargo.toml" <<'TOML'
[package]
name = "swr-package-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[features]
gpui = ["swr/gpui", "dep:swr-gpui", "dep:official"]
gpui-pre = ["swr/gpui-pre", "dep:swr-gpui-pre", "dep:pre"]
nsh = ["swr/nsh", "dep:swr-nsh"]

[dependencies]
swr = { version = "0.1.7", default-features = false }
swr-core = "0.1.4"
swr-gpui = { version = "0.1.4", optional = true }
swr-gpui-pre = { version = "0.1.2", optional = true }
swr-nsh = { version = "0.1.2", optional = true }
official = { package = "gpui", version = "=0.2.2", default-features = false, optional = true }
pre = { package = "gpui-pre", version = "=0.3.4", default-features = false, optional = true }

[patch.crates-io]
TOML

for name in swr-core swr-gpui swr-gpui-pre swr-nsh swr; do
    version=$(jq -r --arg name "$name" '.packages[] | select(.name == $name) | .version' <<< "$metadata")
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
done

cat > "$scratch/consumer/src/lib.rs" <<'RUST'
pub fn shared_client(client: swr::SwrClient) -> swr_core::SwrClient {
    client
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
reject_dependency() {
    if grep -Eq "$1" <<< "$2"; then
        echo "Unexpected dependency matching $1" >&2
        exit 1
    fi
}

# Run the two official GPUI cases last so only they use the Linux workaround.
for features in '' nsh gpui-pre gpui gpui,gpui-pre; do
    if [[ "$features" == gpui && "$(uname -s)" == Linux ]]; then
        # GPUI 0.2.2 pulls in xattr 0.2.3, which uses libc::ENOATTR on Linux.
        # Match the application workaround in docs/gpui.md, not a library pin.
        cat >> "$manifest" <<'TOML'

[target.'cfg(target_os = "linux")'.dependencies]
libc = "=0.2.189"
TOML
    fi
    tree=$(cargo tree --manifest-path "$manifest" --features "$features" --edges normal,build --prefix none)
    if [[ "$features" == nsh ]]; then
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
        grep -q '^gpui v0.2.2' <<< "$tree"
    fi
    if [[ "$features" == *gpui-pre* ]]; then
        grep -q '^gpui-pre v0.3.4' <<< "$tree"
    fi
    reject_dependency '^gpui-pre-platform v' "$tree"
    cargo run --manifest-path "$manifest" --features "$features"
    echo "Verified extracted consumer and dependency closure: ${features:-no-GUI}"
done

core_tree=$(cargo tree --manifest-path "$manifest" -p swr-core --edges normal,build --prefix none)
reject_dependency '^(gpui|nsh)(-[^ ]+)? v' "$core_tree"
echo 'Verified swr-core closure: no GPUI or NSH'
