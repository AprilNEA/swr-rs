# Using swr with Native Shell

Use [NSH](https://nsh.dev)'s `resource` for a load that belongs to one view.
Use `swr-nsh` when multiple views or Rust services should share cached data,
in-flight requests, or invalidation by key.

The same Rust components run on native targets and `wasm32-unknown-unknown`
(Rust 1.97+, NSH 0.10.1). The `nsh` feature alone selects the adapter's
runtime. Add `web` if you also want the facade's `swr::client()`, `WebRuntime`
or `WebEventSource` on wasm. No GPUI or default features are required.

Web support starts with `swr` 0.1.5 and `swr-nsh` 0.1.1. The adapter in
`swr` 0.1.4 was native-only.

```toml
[dependencies]
nsh-core = "0.10.1"
swr = { version = "0.4.0", default-features = false, features = ["web", "nsh"] }
```

## Follow the selected account

Create one `nsh::client()` in a shared owner, such as the app root. Pass a copy
to child components that should share the cache. Create each query once in its
component, then read its state inside a reactive binding.

```rust
use nsh_core::prelude::*;
use swr::nsh;

async fn load_unread((_, id): (&'static str, u64)) -> Result<u32, String> {
    Ok(if id == 42 { 4 } else { 0 }) // Replace with a request for this account.
}

#[component]
fn Inbox() -> impl IntoElement {
    let cache = nsh::client();
    let account = signal(Some(42_u64));
    let unread = cache.query(move |client| {
        let id = account.get()?; // Signed out: unsubscribe and clear the signal.
        Some(client.subscribe(("unread", id), load_unread, Default::default()))
    });

    view()
        .child(text(move || match unread.state().get() {
            None => String::new(),
            Some(s) => match (s.data, s.error) {
                (Some(n), Some(e)) => format!("{n} unread (refresh failed: {e})"),
                (Some(n), None) => format!("{n} unread"),
                (None, Some(e)) => format!("Could not load inbox: {e}"),
                (None, None) => "Loading inbox…".to_owned(),
            },
        }))
        .child(view().on_press(move || { unread.revalidate(); }).child(text("Refresh")))
}
```

`account.set(Some(7))` switches the subscription and redirects `revalidate()`
to account 7. `account.set(None)` disables the query. Read signals in the
subscription closure to track key changes. Ordinary loaders are invoked and
polled **outside NSH**: on Tokio on native, via `spawn_local` on Web. Pass
owned inputs to them. Browser keys, values and errors may be non-`Send`.

`unread.state()` is a read-only signal. Its outer `None` means the client is
starting, the query is disabled, or the subscription closed. For an active
query, `is_loading` describes the first load and `is_validating` includes
background refreshes. A failed refresh can keep the previous data.

## Run a loader in NSH

Use an ordinary fetcher for a context-free transport. For `nsh_core`'s
`fetch`, a signal or an engine-bound RPC, create `owner_fetcher` **once in
the session owner**, not in the first view or a rerunning query effect.
Look up services using `use_context` in the component body and capture the
result. Do not try to restore the engine with `Owner::run` in a browser task.

```rust
use nsh_core::prelude::*;
use swr::{CancellationPolicy, QueryOptions, SwrClient, nsh};

// Mount this owner only after verifying the session.
#[component]
fn Session() -> impl IntoElement {
    let cache = nsh::client_with(
        SwrClient::builder().cancellation_policy(CancellationPolicy::CancelWhenUnused),
    );
    let sites = nsh::owner_fetcher(
        |(_, tenant): (&'static str, u64)| async move {
            let response = fetch(format!("https://example.org/sites/{tenant}")).await?;
            if !response.ok() {
                return Err(format!("HTTP {}", response.status()));
            }
            Ok(response.text())
        },
        || "session ended".to_owned(),
    );
    let verified_tenant = signal(Some(42_u64));
    let first = signal(true);
    let second = signal(true);
    let panel = move |name: &'static str, mounted: Signal<bool>| {
        let sites = sites.clone();
        when(mounted, move || {
            let sites = sites.clone();
            let query = cache.query(move |client| {
                let tenant = verified_tenant.get()?;
                let options = QueryOptions {
                    revalidate_on_focus: false,
                    revalidate_on_online: false,
                    refresh_interval: None,
                    ..Default::default()
                };
                Some(client.subscribe(("sites", tenant), sites.clone(), options))
            });
            view().child(text(move || {
                let Some(s) = query.state().get() else {
                    return format!("{name} idle");
                };
                let data = s.data.as_ref().map_or("Loading", |v| v.as_str());
                match s.error {
                    Some(e) => format!("{name}: {data} ({e})"),
                    None => format!("{name}: {data}"),
                }
            }))
        })
    };
    view()
        .child(view().on_press(move || first.set(false)).child(text("Close A")))
        .child(view().on_press(move || second.set(false)).child(text("Close B")))
        .child(panel("A", first))
        .child(panel("B", second))
}
```

Grant the API host in `nsh.json` and configure CORS for the browser. The
adapter sends each request to its own task under the creating owner. Both
construction and polling happen there, including after `await`. The second
closure supplies a typed error **outside NSH** if a client outlives the
owner. It preserves the application's error type without requiring `Clone`.

Each panel owns a separate query for the same key; both share the session's
cache and loader. Closing A disposes only A's watcher, so B still receives the
shared result. Closing B removes the last consumer. Do not create `owner_fetcher`
inside A: disposing its owner would stop the load even while B needs it.

The default is `KeepRunning`. The example opts into `CancelWhenUnused`, so
after both panels close (and no other subscription, observer or pending fetch
needs the read), SWR drops the pending loader future. NSH Web's `fetch` then
aborts the browser request on the engine pump. This does not preempt arbitrary
blocking I/O or detached tasks, and a custom RPC must propagate cancellation
itself; server-side work is not rolled back. Disposing the session owner also
ends its NSH tasks regardless of the client policy. See
[cancellation semantics](queries.md#cancel-unused-reads).

## Gate queries on a verified session

Neither `nsh::client()` nor `nsh::client_with(...)` installs DOM listeners.
For authenticated data, skip `WebEventSource::attach` and use the options
above on **every** subscriber for the key. An active subscriber can enable
automatic events or a timer for all of them.

1. On hide, disconnect or sign-out, close the gate (`verified_tenant.set(None)`),
   invalidate the application's verification generation and stop manual refreshes.
   Use `peek` for a passive snapshot: `observe` can trigger an existing loader.
2. Coalesce focus, visibility and reconnect events. Verify the session once;
   check that the generation, visibility, connectivity and page are still current
   before accepting the result. Check those conditions before retries as well.
3. After success, enable the subscription. For a forced refresh, invalidate
   the **idle** key first; don't unconditionally refresh again on mount.
   On failure or an identity change, dispose the old session owner and client.
   Use a new client or generation key to isolate pre-pause work when required.
   Never put credentials in a key.

See the [Chrome fixture](../tests/nsh-web/src/lib.rs) for an application-owned
gate that mounts a fresh shared cache only after verification.

## Share an existing cache

- `nsh::client()` captures NSH's Tokio runtime in an owner-scoped task on
  native and uses the browser event loop on Web. `cache.get()`
  returns `None` until the task runs, then a `SwrClient` clone for writes and
  invalidation. `cache.query(...)` waits for readiness automatically.
- `nsh::Client::from(existing.clone())` wraps an existing `SwrClient` immediately.
- `nsh::Query::from_handle(handle)` exposes an existing subscription's first
  snapshot synchronously. For a [typed resource](queries.md), use
  `nsh::observe(binding.observe(Default::default()))` for a read-only signal
  without a refresh action. In both cases, keep the source `SwrClient` alive.

NSH drops each watcher when its owner unmounts or the query changes keys.
`Query` is a copyable signal handle: dropping a copy does not unsubscribe,
and keeping a copy does not extend its owner's lifetime. See the [headless tests](../crates/swr-nsh/tests/nsh.rs)
for examples of sharing, switching accounts, and retrying after failure.

TSX views need a Rust module or component to expose this data. The adapter is
not a TSX package.
