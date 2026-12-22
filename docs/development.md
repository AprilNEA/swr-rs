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

### Performance comparisons

[The benchmark workspace](../tests/perf) builds one Rust source file against
three consumers: `legacy` (crates.io 0.2.1), `baseline` (crates.io 0.3.0) and
`candidate` (the checkout). The packages are not publishable. They share a
separate checked-in lockfile. With Python 3.11+ on a quiet machine, run:

```sh
python3 tests/perf/compare.py                  # baseline -> candidate
python3 tests/perf/compare.py --historical     # legacy -> baseline
```

Each command builds both sides separately with `--release --locked`, checks
the actual core sources and rejects mismatched third-party packages or
features. Two warm-up pairs precede 100 measured pairs. Each pair runs two
fresh processes in alternating order, each with two Tokio workers. Use
`--out <directory>` to retain a run before repeating it. The default is
`tests/perf/target/results/<pair>/`. Keep `metadata.json`, `raw.csv` (including
warm-ups) and `summary.csv` together. The summary reports median ns per unit
and the median and quartiles of **per-pair** percentage changes. Positive
means slower; the ratio of the two medians is a different statistic.

Hot `peek`, hot `CacheOnly`, 1,000-key `CacheOnly` and eight concurrent
readers count individual reads. A write unit includes `set` and `peek`; a
subscription unit includes mount, snapshot and drop. The 64-caller miss
reports batch time divided by callers, **not** independent request latency.
All callers must be pending before one shared loader is released. Timings
include assertions and scheduling, not build time or task teardown.

CI exercises every consumer and archives a six-pair smoke comparison. It
fails on incorrect results, not timing noise. For trend analysis, repeat on
the same hardware, workload hash, compiler and lockfile. Re-run both sides
after any workload change; keep the published baseline fixed until a deliberate
rebaseline. A checkout matching the release is a useful noise control.

### Capacity and sustained load

CI also runs the checkout's [stress tests](../tests/perf/stress) at small
sizes (2,000 keys, one virtual day, two real seconds). Run each separately
for larger measurements; use a release build to avoid debug-only overhead:

```sh
cd tests/perf
SWR_KEYS=100000 cargo test --release --locked --test stress high_cardinality -- --nocapture
SWR_KEYS=100000 cargo test --release --locked --test stress prefix_invalidation -- --exact --nocapture
SWR_KEYS=100000 cargo test --release --locked --test stress idle_reclamation -- --exact --nocapture
# Candidate only: deliberately excluded from the portable/default test run.
SWR_KEYS=100000 cargo test --release --locked --test stress candidate_shared_gc -- --ignored --exact --nocapture
SWR_DAYS=30 cargo test --release --locked --test stress virtual_days -- --nocapture
SWR_SECONDS=900 cargo test --release --locked --test stress wall_clock -- --nocapture
```

- `high_cardinality` pauses Tokio time, invalidates a family, verifies stale
  data and sampled reloads, protects a similar prefix and checks every entry
  after GC. It also bounds scheduling during 10,000 same-interval mounts.
  Start small: the maximum accepted 500,000 keys can consume substantial RAM.
- `prefix_invalidation` creates a fresh cache for each exact 0%, 1% and 100%
  prefix hit ratio. `SWR_KEYS` must be a positive multiple of 100 (default
  2,000, maximum 500,000). There is also one unrelated, observed hot control
  key. A separate OS thread completes its first `peek` before synchronous
  invalidation starts, reads until explicitly stopped, and is joined before
  verification or cleanup. The RAII stop/join guard also handles unwinding.
  `prefix_time` separates `invalidate_ns` (only the public call) and
  `hot_peek_max_ns` (maximum end-to-end hot read over this short window) from
  `prefix_result`, which reports matching keys, actual reloads, hot read
  samples and retained keys. Every entry keeps its old value immediately
  after invalidation; `EnsureFresh` then reloads exactly the matching entries.
  These verification reads and all thread startup/join costs are outside the
  invalidation timer. The read maximum includes API overhead and OS scheduling;
  it is a latency proxy, **not precise lock-wait time**, and does not prove a
  read overlapped the critical section. No elapsed-time limit is asserted.
- `idle_reclamation` inserts finite-idle keys without yielding, so all keys
  coexist with the same paused-clock deadline. It checks payload ownership
  before and after yielding, advances virtual time, and waits for natural
  reclamation while keeping the client alive. `idle_time` reports separate
  population and reclamation wall times; reclamation includes virtual-clock
  advancement and executor draining, not a real 100 ms sleep or a GC-only CPU
  time. `idle_result` reports queued tasks before the first yield, resident
  tasks/timers after yielding, and zero retained keys/payloads. The meter's
  final `tasks`/`timers` lines give lifetime totals, peaks and live counts.
- `candidate_shared_gc` checks two bursts of `SWR_KEYS` keys plus two controls.
  Strictly decreasing deadlines must queue just one task before the first
  yield. Once that task is asleep, mixed earlier deadlines must reuse it.
  Ten checkpoints verify individual keys and payload lifetimes before and
  after each deadline group. The test then repeats the equal-deadline idle
  workload. It bounds peak tasks and timers, not the number of batches to
  drain a large backlog. Use `--ignored --exact` on the candidate only; the
  portable suite can still run unchanged on earlier releases.
- `virtual_days` advances one hour at a time (up to 365 days). It verifies
  progress, stale data during errors, recovery and pending-loader cancellation.
  It is a clock test, not elapsed uptime.
- `wall_clock` uses two Tokio threads with four concurrent callers on one
  cache for at least the requested seconds (up to 86,400). An epoch touches
  6,144 new keys, overwrites and reads each, and cancels and reopens 192
  shared loads while a resident query polls. Each epoch must release its
  payloads and finish in time. Measurements include the last complete epoch.

The meter tracks SWR tasks and timers, not executor housekeeping. Both must
drain **before** the executor shuts down. No abort or cache reset counts as
GC. These workloads use a 100 ms idle timeout to exercise many GC cycles;
they do not establish a byte cap. To measure peak RSS, time the **test
executable** printed by `cargo test --release --locked --test stress --no-run`,
not compilation (`/usr/bin/time -l` on macOS, `-v` on Linux). Pass
`--exact <test-name> --nocapture` to that executable.

For a pre-release 0.3.1 comparison, copy the **entire same stress directory**
into an isolated 0.3.1 consumer, register `stress/main.rs` as its test target,
and use the same Tokio features (`rt-multi-thread`, `time`, `sync`, `test-util`).
Run `prefix_invalidation` and `idle_reclamation` separately on both consumers
with identical `SWR_KEYS`, release profile, compiler, resolved third-party
versions and hardware. Alternate fresh test processes and retain raw output;
these are descriptive measurements, not statistically paired benchmarks or
timing gates. Keep time lines separate from correctness/resource lines. The
existing meter's ten-second virtual drain timeout is a liveness guard, not
a performance threshold. Do not run `candidate_shared_gc` on the 0.3.1 side.
This manual comparison does not change the 0.3.0 baseline, lockfiles, or
`compare.py` protocol described above. Re-run both sides whenever the test
sources change; the original `high_cardinality` workload and output remain
available unchanged.

### Workspace checks and minimum Rust versions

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
rustup target add --toolchain 1.85.0 wasm32-unknown-unknown
cargo +1.85.0 check --locked -p swr-runtime-web -p swr --lib --target wasm32-unknown-unknown
cargo +1.85.0 check --manifest-path tests/msrv/Cargo.toml
```

The last check imports Tokio and both HTTP integrations from a fresh
[downstream application](../tests/msrv). The full workspace lock includes
ICU 2.4, which requires Rust 1.88. The application uses Cargo resolver 3 to
select dependencies compatible with Rust 1.85 instead. Its lockfile is local;
delete `tests/msrv/Cargo.lock` to repeat a clean CI resolution. A lockfile
generated with a newer compiler is not necessarily compatible with Rust 1.85.

CI also checks each native adapter **and** its facade feature on the first
patch release of its declared Rust version. Run each in a separate invocation
to avoid unifying optional features. These are library checks, not a promise
about the compiler required by test-only platform dependencies.

```sh
cargo +1.97.0 check --locked -p swr-nsh -p swr --no-default-features --features swr/nsh --lib
cargo +1.98.0 check --locked -p swr-gpui-pre -p swr --no-default-features --features swr/gpui-pre --lib
cargo +1.100.0 check --locked -p swr-gpui -p swr --no-default-features --features swr/gpui --lib
```

## Wasm: Node and browser

Use the `wasm32-unknown-unknown` target. CI runs `smoke` on Node 24 and
`browser` on Chrome. The Chrome command skips the Node suite. The Node script
uses a `wasm-bindgen-test-runner` matching the root lockfile and installs it
under `target/` if missing or mismatched. It rejects a skipped suite.

```sh
cargo check --locked -p swr-core -p swr-runtime-web -p swr --target wasm32-unknown-unknown
bash .github/scripts/test-wasm-node.sh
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
