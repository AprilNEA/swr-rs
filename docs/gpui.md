# Using swr with GPUI

Pick the adapter that matches the GPUI package your application uses. Both
run fetches and timers on GPUI's executors, without a Tokio runtime. The
application owns platform startup; `swr-core` owns the cache.

| Application dependency | Adapter | Feature | Example |
| --- | --- | --- | --- |
| `gpui` (`^0.2.2`) | `swr-gpui` | `gpui` | [Status view](../crates/swr-gpui/examples/status.rs) |
| `gpui-pre` (`^0.3.4`) | `swr-gpui-pre` | `gpui-pre` | [Pre-release status view](../crates/swr-gpui-pre/examples/status.rs) |

## Install one adapter

These are the tested registry versions. Pin the application backend and commit
the application's lockfile. Both adapters require Rust 1.98 or later and target
native platforms. See [development and testing](development.md) for Linux
prerequisites and macOS shader options.

### gpui

```toml
[dependencies]
swr = { version = "0.1.5", default-features = false, features = ["gpui"] }
gpui = "=0.2.2"
```

Start the app with `gpui::Application::new()` and create the client with
`swr::gpui::client(cx)`.

On Linux, `gpui 0.2.2` pulls in `xattr 0.2.3`, which references `libc::ENOATTR`.
If your build fails with `cannot find value ENOATTR` (reproduced with `libc`
0.2.190–0.2.192), add this to the **application's** `Cargo.toml` and rebuild:

```toml
[target.'cfg(target_os = "linux")'.dependencies]
libc = "=0.2.189"
```

This workaround is specific to the official GPUI dependency chain. The `swr`
crates don't pin `libc`.

### gpui-pre

```toml
[dependencies]
swr = { version = "0.1.5", default-features = false, features = ["gpui-pre"] }
gpui = { package = "gpui-pre", version = "=0.3.4", default-features = false }
gpui_platform = { package = "gpui-pre-platform", version = "=0.3.4", features = ["font-kit", "wayland", "x11"] }
```

Start the app with `gpui_platform::application()` and create the client with
`swr::gpui_pre::client(cx)`. The adapter only uses the platform crate as a dev
dependency for its example. Your application chooses its platform features.

## Connect a view

Keep the client alive at application scope. Subscribe to a key and pass the
handle to `Query::from_handle(handle, cx)` from the matching adapter. Observe
`query.state()` to notify the view and call `query.read(cx)` during render.
`query.revalidate()` refreshes the same key on the same client. The older
`Query::new(&client, handle, cx)` ignores its client argument.

The two features are additive, but their `App`, `Entity`, `Task`, and `Context`
types are distinct. Renaming `gpui-pre` to `gpui` in Cargo doesn't change
package identity. Building both adapters together does not mean two platform
event loops can run in the same application. Each adapter disables its backend's
default features and only depends on its own distribution.

## Using a Git revision of GPUI

For the `gpui` package only, put a patch in the application's root manifest:

```toml
[patch.crates-io]
gpui = { git = "https://github.com/zed-industries/zed", rev = "<verified-full-revision>", version = "=0.2.2" }
```

Replace the placeholder with a revision you have tested. The package version
must satisfy the adapter's `^0.2.2` requirement and the application's pin.
The explicit version also distinguishes the real package from same-name test
fixtures. Update the lockfile and check `cargo tree -i gpui`: all users of
GPUI types must resolve to the same source as well as the same version.

Zed does not supply a package named `gpui-pre`, so this patch cannot replace
that dependency. Git snapshots may change startup APIs, platform crates,
features, or compiler requirements without changing the version number. You
may need `gpui_platform` and other Zed crates from the same revision.

For example, the adapter library and a minimal consumer built on Linux with
Rust 1.98.1 against [this Zed revision](https://github.com/zed-industries/zed/commit/69164008341295ad481bb11c0334a712ca8c23e3)
with defaults disabled. That check did not cover startup or the adapter test
suite. The registry releases above remain the supported baseline.
