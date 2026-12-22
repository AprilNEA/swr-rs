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
| `user.revalidate()` | Request a refresh using the loader already registered for this key. |

Only `RemoteResource` provides `fetch`, `subscribe`, and `revalidate`. Keep the client and
the observer or handle alive while watching. Updates may coalesce, so read the
latest snapshot after `changed().await` instead of counting notifications.
`is_loading` means the first request has no data to show. `is_validating` also
covers background refreshes with data still available.

`QueryState::is_optimistic` tells you whether `data` is an unconfirmed overlay.
`is_mutating` stays true until *all* writes settle, even if the winning write
has already committed. A write without an overlay sets only `is_mutating`.
Conversely, a non-populating `SwrClient::mutate` can leave an overlay visible
after the write ends. `updated_at` always refers to committed data.

`CacheOnly` never starts a request, but a hit can register the first loader
and extend the entry's lifetime. Use `peek()` for a side-effect-free read.
`QueryOptions::stale_time` controls freshness, not request deduplication.
Explicit refreshes and interval ticks can run inside that window.

`EnsureFresh` can return a fresh committed value during a poll or manual
refresh. An explicit invalidation overrides that window: even if the value
was just written, `EnsureFresh` joins the replacement read. An interrupted
or failed read does not clear the invalidation.

## Polling

Set `QueryOptions::refresh_interval` on a subscription or observer. A key
has one shared timer and needs a registered loader to issue a request. The
shortest positive interval wins; `None` and zero contribute no interval.
`stale_time` does not gate polling. A passive observer is not a pause switch
for another subscriber.

The clock starts when polling is enabled. An accepted fetch completion
(success or error) or a tick starts the next period. Changing the shortest
interval recalculates from that anchor, not from the time the subscriber
arrived. For example, a five-second poller joined at second four by a
one-second poller becomes due immediately. Returning to five seconds before
the timer runs restores the original deadline at second five. A delayed
wake does not replay missed ticks. A busy entry does not start a second
request. The last polling lease cancels the timer. A deadline beyond the
clock's range does not arm a sleeper.

If the executor drops a polling task, the next cache command (even for a
different key) starts recovery. Many lost timers are retried in bounded
batches across commands. Subscribing again at the same interval rechecks
that key immediately and keeps the original deadline. If it has passed, the
key gets one tick, not a burst. `peek()` and `stats()` never restart timers.
Recovery needs another command and a working runtime.

Polling is opt-in, not a cache size limit. GC only removes idle entries;
choose a finite `gc_time` and optionally limit the number of idle keys.
Keep a `SwrClient` alive, use `downgrade()` when a stored loader needs the
client, and avoid cyclic dependencies between loaders. Use an explicit
transport timeout for work that might never complete.

## Bound and observe idle entries

The default is 300 seconds of idle retention with no count limit. For example,
inside a Tokio task, keep only the most recently used idle key:

```rust
use swr::{CacheStats, SwrClient};

let client = SwrClient::builder()
    .max_idle_entries(1)
    .build(swr::default_runtime());
client.set::<_, u32, ()>("first", 1);
client.set::<_, u32, ()>("second", 2);
let stats: CacheStats = client.stats();
assert_eq!((stats.idle_entries, stats.evictions), (1, 1));
assert!(client.peek::<_, u32, ()>("first").is_none());
```

A write, a cache hit (including `CacheOnly`) or a transition back to idle
makes the entry most recent. `peek()`, `stats()` and invalidating an already
idle key do not. Ties follow the order of operations under the client lock.
`max_idle_entries(0)` keeps concurrent work shareable but drops results as
soon as there is no demand or pending work. Even `Duration::MAX` does not
exempt an idle entry from capacity eviction. Bound key diversity and payload
sizes separately: this is neither a byte budget nor a cap on active queries.

One client-level alarm serves finite idle deadlines. Large sets of due keys
are collected in batches, outside the polling schedule. Extending a deadline
can reuse an earlier wake, which checks the new deadline before collecting.
Moving a deadline earlier interrupts the existing sleep. If several deadlines
move earlier before the task runs, it picks up the earliest one in a single wake.
The optional capacity index adds logarithmic work on idle hits. Without a
limit, ordinary hot hits that extend an existing deadline do not reindex it.

`stats()` takes the same lock as `peek()` but does not scan the cache. Clones
see the same snapshot. `entries` includes `idle_entries`. `subscribers` counts
live subscriptions and observers, not direct `fetch` calls. `inflight` counts
shared read flights, not writes or detached transports. `deduplicated` counts
attempts that joined an existing flight, not fresh hits. `evictions` counts
capacity removals and `expirations` counts timed removals. These last three
counters accumulate for the lifetime of the client, saturating at `u64::MAX`.

## Request a refresh

`revalidate()` on a remote binding, handle, `Revalidator`, or client returns
a `RevalidateOutcome` immediately, as do `client.revalidate_key(...)` and the
GPUI and NSH query adapters. This reports scheduling, not network success.

| Outcome | Meaning |
| --- | --- |
| `Started` | A new read was scheduled. |
| `AlreadyInFlight` | An existing read covers the request. |
| `Deferred` | Writes are pending. Repeated requests coalesce into one read after the last write, even across `set` or `Replace`. |
| `NoFetcher` | The entry has no loader. Register one with `subscribe` or `fetch`. |
| `NoEntry` | The entry is missing or was collected, or an NSH query is inactive. Refresh does not create entries. |
| `ClientGone` | The weak refresh capability outlived its client. |

Use a wildcard arm when matching this non-exhaustive enum. To see the result,
follow `changed()` while `is_mutating` or `is_validating` is true, then check
`data` and `error`. In callbacks that return `()`, use a semicolon to discard
the decision: `move || { handle.revalidate(); }`.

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
must not cancel itself on return. A **fresh** hit does not keep an unrelated
poll alive after the last consumer leaves. Explicit refreshes of idle keys and writes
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
Invalidating an already idle entry does not extend its GC deadline. This applies
whether you invalidate one resource, a family, or a prefix. A stream of updates
cannot keep unused entries alive. Reading a `CacheOnly` hit still renews the
idle lifetime; `peek()` does not. Family and prefix operations still scan the
cache under the client lock. They skip watch publication for idle keys with
no listeners. Prefer an exact resource when you already know the key.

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

If a write interrupts a first load or refresh, failure, cancellation, or
`KeepCommitted` restarts the read for remaining subscribers. `Replace` or
`set` can satisfy that read locally. An invalidation received **after** the
winning write began still requires a refresh even if it returns `Replace`.
