# Upgrading from 0.3 to 0.4

Use `swr = "0.4.1"` and update any direct `swr-*` dependencies together.
Types from different minor versions are distinct. The core still targets Rust
1.85, has no mandatory UI dependency, and takes the same `Runtime`. Existing
client construction, loaders, policies and query options need no source edits.
For older changes, see [upgrading from 0.2](migration-0.3.md).

## Check idle lifetimes

**Also fixed in 0.3.2:** invalidating an already idle key is a stale mark, not
an access. Repeated exact, family or prefix invalidations cannot keep such a
key alive. A real cache hit still restarts the idle period; `peek` never does.
Use an observer to retain data that must stay available to a view. An active
entry with a loader still revalidates on invalidation.

**New in 0.4:** finite idle deadlines share a client-level GC alarm. Custom
runtimes must not infer the number of entries from the number of sleepers.
Cancellation and rearming can briefly overlap, and large groups expire in
bounded batches. A delayed executor can collect later than the deadline.
If the executor drops the shared GC task, the next cache command (such as
`set` or `fetch`) rechecks the pending deadlines and schedules a new wake
if needed. There is no automatic retry on a stopped executor, and `peek`
and `stats` do not schedule work.

**Fixed in 0.4.1:** the same recovery rule now applies to dropped polling
tasks. An unchanged interval keeps its original deadline, and missed periods
do not queue multiple refreshes. Earlier idle deadlines now wake the existing
GC task instead of spawning a replacement for each change. No runtime or
application changes are required.

This does not merge polling intervals, change fetch deduplication or replace
transport timeouts. Prefix and family invalidations still scan the cache;
idle keys without listeners no longer need a watch notification.

## Decide whether to bound retention

By default there is no capacity limit. Use
[`max_idle_entries`](queries.md#bound-and-observe-idle-entries) when users move
through many distinct keys. It evicts the least recently used **idle** entry,
including entries with no finite deadline. It never drops a pending write,
shared read, waiting caller or live subscription to meet that limit. Thus the
total entry count can exceed the limit. Zero is useful for sharing concurrent
work without keeping completed results around for later reads. In particular,
`set` on an unused key with a zero limit leaves nothing for a later `peek`.

`client.stats()` returns a snapshot, not a stream. Read `evictions` for
capacity pressure and `expirations` for time-based removals. Neither is a
count of bytes freed: callers may still own returned `Arc`s. No additional
feature, metrics backend, or global singleton is required.

## Check host ownership

For two views backed by the same cache, see the [GPUI example](gpui.md) and
[NSH example](nsh.md). Keep the loader owner alive for the whole shared
session, but scope subscriptions to the views that consume them.
