# Using swr with Native Shell

For one component loading data from a signal, [NSH](https://nsh.dev)'s own
`resource` already keeps the previous value during refresh. Use `swr` when
several views or Rust services need to share cached values, in-flight requests,
or invalidation by key.

This recipe uses **native Rust**, `nsh-core 0.10.1`, and `swr 0.1.3`. It needs
neither GPUI nor a separate NSH adapter. Add `swr = "0.1.3"` to the Rust
crate's dependencies.

## Watch a query from an NSH owner

Create the client inside an NSH `spawn` task. On native NSH 0.10.1, the engine
enters Tokio when it polls that task. A synchronous component body need not
have a current Tokio runtime, and `swr::client()` panics without one.

Call this helper once in a shared owner, such as the root of the inbox, and
pass its read-only signal to the views that display the count:

```rust
use nsh_core::prelude::*;
use swr::QueryState;

async fn load_unread(_: &'static str) -> Result<u32, String> {
    Ok(4) // Replace with a Send-safe Rust data source.
}

pub fn watch_unread() -> ReadSignal<Option<QueryState<u32, String>>> {
    let state = signal_with(None, SignalEquals::Never);
    effect(move || {
        spawn(async move {
            let client = swr::client();
            let mut query = client.subscribe("inbox:unread", load_unread, Default::default());

            state.set(Some(query.snapshot()));
            while query.changed().await.is_ok() {
                state.set(Some(query.snapshot()));
            }
        });
    });
    state.read_only()
}
```

Read the signal **inside a binding**. `None` means the task hasn't started.
Once a snapshot arrives, use `is_loading` for the first load and
`is_validating` for refresh activity. Keep showing `data` if a refresh also
sets `error`. `SignalEquals::Never` works without `QueryState: PartialEq`.

## Lifetime and refresh

The task holds both the client and the subscription. When the owner goes away,
NSH cancels the task. Dropping the handle unsubscribes, but doesn't cancel a
shared request already in flight. To keep cached data across views, store one
client in the app's Rust store and give each watcher a clone.

Native loaders must return `Send` futures. Keep NSH signals on the engine
thread, outside the loader. Only the watcher writes the signal.

For manual refresh, save `query.revalidator()` before entering the loop and
call `revalidate()` from an event handler. The revalidator alone keeps neither
the client nor the subscription alive.

## TSX and WebAssembly

A TSX view cannot import the Rust crate directly. Expose the data through an
NSH Rust module or component, or use NSH's `resource` for a TSX-only app.
The Tokio setup above is native-only. The `swr` browser runtime is a separate
integration, not a tested NSH Web bridge.
