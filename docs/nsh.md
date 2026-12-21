# Using swr with Native Shell

Use [NSH](https://nsh.dev)'s `resource` for a load that belongs to one view.
Use `swr-nsh` when multiple views or Rust services should share cached data,
in-flight requests, or invalidation by key.

The adapter targets **native Rust** (Rust 1.97+, NSH 0.10.1). The `nsh` feature
is available from Git, not in `swr 0.1.3` on crates.io. It does not require GPUI
or the default `swr` features.

```toml
[dependencies]
nsh-core = "0.10.1"
swr = { git = "https://github.com/AprilNEA/swr-rs", default-features = false, features = ["nsh"] }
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
        .child(view().on_press(move || unread.revalidate()).child(text("Refresh")))
}
```

`account.set(Some(7))` switches the subscription and redirects `revalidate()`
to account 7. `account.set(None)` disables the query. Read signals in the
subscription closure, not the loader: native loaders must be `Send` and may
run on another thread.

`unread.state()` is a read-only signal. Its outer `None` means the client is
starting, the query is disabled, or the subscription closed. For an active
query, `is_loading` describes the first load and `is_validating` includes
background refreshes. A failed refresh can keep the previous data.

## Share an existing cache

- `nsh::client()` captures NSH's Tokio runtime in an owner-scoped task. A
  synchronous component body may not have a current runtime. `cache.get()`
  returns `None` until the task runs, then a `SwrClient` clone for writes and
  invalidation. `cache.query(...)` waits for readiness automatically.
- `nsh::Client::from(existing.clone())` wraps an existing `SwrClient` immediately.
- `nsh::Query::from_handle(handle)` exposes an existing subscription's first
  snapshot synchronously. For a [typed resource](queries.md), use
  `nsh::observe(binding.observe(Default::default()))` for a read-only signal
  without a refresh action. In both cases, keep the source `SwrClient` alive.

NSH drops each watcher when its owner unmounts or the query changes keys.
Keeping a copy of `Query` does not extend that lifetime. Unsubscribing does not
cancel an in-flight request shared by other views. See the [headless tests](../crates/swr-nsh/tests/nsh.rs)
for examples of sharing, switching accounts, and retrying after failure.

TSX views need a Rust module or component to expose this data. The adapter is
not a TSX package or a WebAssembly runtime.
