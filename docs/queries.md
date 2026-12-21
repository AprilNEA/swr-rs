# Sharing queries across callers

A `SwrClient` owns one cache. Clone the client to share it. Create a separate
client for data that must stay isolated, or put every input that affects the
result in the key, including account, tenant, locale, and filters.

## Choose a key

A string or tuple and an async function are enough for a one-off query. For
dynamic keys, the value and error types are part of the cache identity. A
normal `fetch` or `subscribe` replaces the stored loader for that entry, so
use the same loader wherever you use the same key.

When several callers need the same query, implement `Resource` once. Its type
identifies the family, `segments()` identifies a member, and `Data` and
`ReadError` fix the types for every caller. Add `RemoteResource` only if the
resource knows how to load itself.

```rust
use swr::{IntoSegments, RemoteResource, Resource};

#[derive(Clone)]
struct UserName {
    tenant: u64,
    id: u64,
}

impl Resource for UserName {
    type Data = String;
    type ReadError = std::io::Error;

    fn segments(&self) -> impl IntoSegments {
        ("user", self.tenant, self.id)
    }
}

impl RemoteResource for UserName {
    async fn load(self) -> Result<String, Self::ReadError> {
        Ok(format!("user-{}", self.id))
    }
}
```

Bind it with `let user = client.resource(UserName { tenant: 3, id: 1 });`.
Binding alone doesn't create an entry or start a request. Two resource types
with identical segments never share data. Switching from a raw tuple to a
resource also starts a separate entry.

## Read or watch one user

| Call | Behavior |
| --- | --- |
| `user.peek()` | Inspect the current snapshot without I/O, loader registration, or extending the entry's lifetime. `None` means no entry. |
| `user.fetch(policy).await` | Get one `Arc<String>` or a read error using the resource's loader. |
| `user.observe(opts)` | Watch without supplying a loader or gaining a manual refresh method. An existing loader can still refresh automatically. |
| `user.subscribe(opts)` | Register the loader and get a handle with `snapshot()`, `changed()`, and `revalidate()`. |

Only `RemoteResource` provides `fetch` and `subscribe`. Keep the client and
the observer or handle alive while watching. Updates may coalesce, so read the
latest snapshot after `changed().await` instead of counting notifications.
`is_loading` means the first request has no data to show. `is_validating` also
covers background refreshes with data still available.

`CacheOnly` never starts a request, but a hit can register the first loader
and extend the entry's lifetime. Use `peek()` for a side-effect-free read.
`QueryOptions::stale_time` controls freshness, not request deduplication.
Explicit refreshes and interval ticks can run inside that window.

**Waiting for a refresh:** `EnsureFresh` is not a way to join every running
refresh. If you invalidate a recently written value and start a
background refresh, a subsequent `EnsureFresh` can still return the previous
value within its freshness window. To see the outcome, use a subscription,
wait while `snapshot().is_validating` is true, then inspect `data` and `error`.

## Cancel unused reads

By default (`CancellationPolicy::KeepRunning`), a read can finish and warm the
cache after all its callers leave. To cancel reads that nobody needs, choose
the policy once for the shared client (in a Tokio task or in the browser):

```rust
use swr::{CancellationPolicy, SwrClient};

let client = SwrClient::builder()
    .cancellation_policy(CancellationPolicy::CancelWhenUnused)
    .build(swr::default_runtime());
```

Subscriptions, observers and pending `fetch` calls share a request. Dropping
one consumer doesn't interrupt the others. On the last drop SWR retires the
request, clears `is_validating` and drops the loader future, including any
`Retry` backoff. A late reply cannot replace newer data. Cancellation does
not publish a fetch error or erase the previous value. The next subscription
can load again.

A stale hit that returns immediately asks for a **background** refresh: it
must not cancel itself on return. Explicit refreshes of idle keys and writes
also have a lifecycle independent of a view. To keep a prefetch that waits
for a result alive, keep awaiting it.

Dropping a future only stops the transport if the transport supports it.
For browser `fetch`, wire an `AbortController` to the request and abort on
drop, or use [NSH's owner-scoped loader](nsh.md#run-a-loader-in-nsh). A
detached task, a blocking thread or an RPC without a cancel protocol can
continue. Cancellation never guarantees rollback on a server.

## Invalidate the right entries

- `user.invalidate()` marks just this tenant and user stale.
- `client.invalidate_family::<UserName>()` marks every `UserName` in this client stale.
- `client.invalidate("user")` matches the segment prefix across **both** resource families and dynamic keys. Signed and unsigned integer segments are distinct.

Active entries with a loader refetch. Idle entries stay stale until needed.

## Apply an optimistic edit

The [runnable example](../crates/swr/examples/quickstart.rs) edits a name. The
caller gets a revision number, but the cache only stores the new name:

```rust
let revision = user
    .mutate(Some("renaming…".to_owned()), async {
        Ok::<_, &'static str>((42u64, swr::CacheWrite::Replace("April".to_owned())))
    })
    .await
    .unwrap();
assert_eq!(revision, 42);
assert_eq!(user.peek().unwrap().data.unwrap().as_str(), "April");
```

`Binding::mutate` can also return `CacheWrite::KeepCommitted` to keep the
previous value or `CacheWrite::Invalidate` to mark it stale. Observers and
stale-while-revalidate reads see the optimistic value; `EnsureFresh` never
accepts it. Failure or cancellation removes the temporary value without
turning a write error into a read error.

If two edits overlap, **the last one started wins**, even if the earlier one
finishes last. An async write starts on its first poll. A later `set` also
supersedes a pending edit. Superseded commands still return their results to
their callers, but cannot commit or roll back the cache. Refresh waits for
all outstanding writes to finish.
