# Migrating from 0.1.7 to 0.2

If you use only `swr` with Tokio, HTTP, Web, or Native Shell, the version
change is enough. GPUI users also need to check the backend version and
how they construct queries.

## Update package versions together

All nine workspace packages share the same 0.2.x version: `swr`, `swr-core`, `swr-runtime-tokio`,
`swr-runtime-web`, `swr-reqwest`, `swr-ureq`, `swr-gpui`, `swr-gpui-pre`, and
`swr-nsh`. Update the facade and any direct `swr-*` dependencies together;
otherwise Cargo can resolve separate core versions with incompatible types.
The facade's feature names are unchanged.

Change `swr = "0.1.7"` to `swr = "0.2.1"`; `cargo update` alone cannot cross
this version boundary. To test before publication, use local paths for all
SWR packages. Keep your existing Tokio dependency. See the
[README](../README.md#quick-start) for the full example and
[development guide](development.md) for checks.

## Migrate GPUI applications

- If you enable `gpui`, upgrade to **Rust 1.100 or later**. The macros in
  official GPUI 0.3.0 use `str::trim_prefix`. `gpui-pre` alone still supports
  Rust 1.98.
- The official adapter now requires `gpui` **^0.3.0**, not ^0.2.2. Update the
  application's GPUI dependency and use `gpui_platform` 0.3.0 for startup.
  GPUI 0.2 and 0.3 types cannot be mixed.
- Start with `gpui_platform::application()`. For window creation, use
  `.detach_and_log_err(cx)` rather than the old synchronous `.unwrap()` pattern.
- Remove any Linux `libc = "=0.2.189"` workaround added for GPUI 0.2.2. The
  official 0.3 dependency chain no longer needs it.
- The pre-release adapter still uses `gpui-pre` and `gpui-pre-platform`
  **^0.3.4**. It remains a separate package distribution, not an alias for
  official GPUI 0.3.
- Both adapters remove `Query::new(&client, handle, cx)`, whose client argument
  was ignored. Replace it with `Query::from_handle(handle, cx)`.
- Keep a `SwrClient` in the app or view for as long as its queries are used.
  Queries and their refresh capabilities hold weak client references; owning
  a query alone does not keep the cache alive. Both status examples retain
  the client in the view.

See [GPUI installation and source compatibility](gpui.md) for manifests and
macOS shader options.

## If you are upgrading from an earlier 0.1.x

These are **already present in 0.1.7**, not new 0.2 changes:

- `revalidate()` returns the non-exhaustive `RevalidateOutcome`. It reports
  scheduling, not network success. Use a wildcard match arm; discard the result
  with a semicolon in callbacks that return `()`.
- `QueryState` includes `is_optimistic` and `is_mutating`. Use
  both fields when constructing state in tests; older exhaustive struct
  literals need to supply them explicitly.

The [query guide](queries.md#request-a-refresh) documents these outcomes and
[optimistic state](queries.md#read-or-watch-one-user). Existing 0.1.7 callers
should not treat them as additional API migrations in 0.2.
