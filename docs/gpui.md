# Using swr with GPUI

Pick the adapter that matches the GPUI package your application uses. Both
run fetches and timers on GPUI's executors, without a Tokio runtime. The
application owns platform startup; `swr-core` owns the cache.

| Application dependency | Adapter | Feature | Example |
| --- | --- | --- | --- |
| `gpui` (`^0.3.0`) | `swr-gpui` | `gpui` | [Status view](../crates/swr-gpui/examples/status.rs) |
| `gpui-pre` (`^0.3.4`) | `swr-gpui-pre` | `gpui-pre` | [Pre-release status view](../crates/swr-gpui-pre/examples/status.rs) |

## Install one adapter

Both adapters target native platforms. Use Rust 1.100 or later for `gpui`
and Rust 1.98 or later for `gpui-pre` alone. To try a local checkout,
replace `version` in the `swr` dependency with a `path`
to `crates/swr`, leaving the feature flags unchanged. See
[development and testing](development.md) for Linux prerequisites and macOS
shader options, and the [migration guide](migration-0.2.md) for 0.1.7 upgrades.

### gpui

```toml
[dependencies]
swr = { version = "0.3.0", default-features = false, features = ["gpui"] }
gpui = { version = "0.3.0", default-features = false }
gpui_platform = { version = "0.3.0", features = ["font-kit", "wayland", "x11"] }
```

Start the app with `gpui_platform::application()` and create the client with
`swr::gpui::client(cx)`. Detach window creation with `.detach_and_log_err(cx)`.
The official GPUI 0.3 dependency chain no longer needs the Linux `libc` pin
used as a workaround for GPUI 0.2.2.

### gpui-pre

```toml
[dependencies]
swr = { version = "0.3.0", default-features = false, features = ["gpui-pre"] }
gpui = { package = "gpui-pre", version = "0.3.4", default-features = false }
gpui_platform = { package = "gpui-pre-platform", version = "0.3.4", features = ["font-kit", "wayland", "x11"] }
```

Start the app with `gpui_platform::application()` and create the client with
`swr::gpui_pre::client(cx)`.

Both adapters only use their platform crate as a dev dependency for examples
and platform-specific testing. Your application chooses its platform features;
the manifests above use the same features as the repository examples. On macOS
without Xcode's optional Metal Toolchain, enable
`gpui_platform/runtime_shaders` for either adapter's tests or example.

## Connect a view

Keep the client alive at application or view scope. Subscribe to a key and pass
the handle to `Query::from_handle(handle, cx)` from the matching adapter. Observe
`query.state()` to notify the view and call `query.read(cx)` during render.
`query.revalidate()` refreshes the same key on the same client. Queries use weak
client references, so retaining a query alone does not retain the cache. Both
status examples store the `SwrClient` in the view.

The old `Query::new(&client, handle, cx)` entry point, which ignored its client
argument, is removed in 0.2. Use `Query::from_handle(handle, cx)` instead.

The two features are additive, but their `App`, `Entity`, `Task`, and `Context`
types are distinct. Renaming `gpui-pre` to `gpui` in Cargo doesn't change
package identity. Building both adapters together does not mean two platform
event loops can run in the same application. Each adapter disables its backend's
default features and only depends on its own distribution.

## Using a Git revision of GPUI

For the official distribution, put patches in the application's root manifest:

```toml
[patch.crates-io]
gpui = { git = "https://github.com/zed-industries/zed", rev = "<verified-full-revision>", version = "0.3.0" }
gpui_platform = { git = "https://github.com/zed-industries/zed", rev = "<verified-full-revision>", version = "0.3.0" }
```

Replace both placeholders with the same revision you have tested. Package
versions must satisfy the adapter's ^0.3.0 requirement and the application's
requirements. Update the lockfile and check `cargo tree -i gpui`: all users of
GPUI types must resolve to the same source as well as the same version.
Additional Zed crates may need patches from that revision, too.

Zed does not supply a package named `gpui-pre`, so these patches cannot replace
that dependency. Git snapshots may change startup APIs, platform crates,
features, or compiler requirements without changing the version number.
Validate startup and the adapter tests before adopting a snapshot; the registry
versions above are the compatibility baseline for this checkout.
