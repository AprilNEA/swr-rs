#!/usr/bin/env bash
# Run from the repository root. The NSH Web host has a separate lockfile.
set -euo pipefail
export CARGO_TERM_COLOR=never
target=wasm32-unknown-unknown
package=$(cargo tree --locked --target "$target" -p wasm-bindgen --depth 0 --prefix none)
version=${package#wasm-bindgen v}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
runner=wasm-bindgen-test-runner
if [[ $($runner --version 2>/dev/null || true) != "$runner $version" ]]; then
    root="$PWD/target/wasm-runner/$version"
    cargo install --root "$root" --locked --version "=$version" --bin "$runner" wasm-bindgen-cli
    export PATH="$root/bin:$PATH"
fi
node --version
"$runner" --version
export CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER="$runner"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
cargo test --locked -p swr-runtime-web --target "$target" --test smoke | tee "$log"
# wasm-bindgen can exit successfully when the selected host skips this suite.
grep -Eq 'test result: ok\. [1-9][0-9]* passed; 0 failed;' "$log"
