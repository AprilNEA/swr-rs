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
swr = { version = "0.4.0", default-features = false, features = ["gpui"] }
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
swr = { version = "0.4.0", default-features = false, features = ["gpui-pre"] }
gpui = { package = "gpui-pre", version = "0.3.4", default-features = false }
gpui_platform = { package = "gpui-pre-platform", version = "0.3.4", default-features = false, features = ["font-kit", "wayland", "x11"] }
```

Start the app with `gpui_platform::application()` and create the client with
`swr::gpui_pre::client(cx)`. In `gpui-pre 0.3.4`, `cx.open_window(...)`
returns a `Result`, not the task returned by official GPUI 0.3. Handle the
error directly (for example, `.expect("open window")` in a minimal example);
do not call `.detach_and_log_err(cx)` on that result.

Both adapters only use their platform crate as a dev dependency for examples
and platform-specific testing. Your application chooses its platform features;
the manifests above use the same features as the repository examples. On macOS
without Xcode's optional Metal Toolchain, enable
`gpui_platform/runtime_shaders` for either adapter's tests or example.

## Connect a view

Share one client at application or session scope. Each view owns its own
`Query` and GPUI observer subscription; client clones share the cache and
in-flight read. Here is a minimal view using the official adapter (use
`swr::gpui_pre::Query` for `gpui-pre`):

```rust
use gpui::{Context, IntoElement, Render, Subscription, Window, div, prelude::*};
use swr::{SwrClient, gpui::Query};

async fn load_status(_: &'static str) -> Result<String, String> {
    Ok("Ready".to_owned()) // Replace with an async request.
}

struct StatusView {
    query: Option<Query<String, String>>,
    subscription: Option<Subscription>,
    _client: SwrClient,
}

impl StatusView {
    fn new(client: SwrClient, cx: &mut Context<Self>) -> Self {
        let handle = client.subscribe("status", load_status, Default::default());
        let query = Query::from_handle(handle, cx);
        let subscription = cx.observe(query.state(), |_, _, cx| cx.notify());
        Self { query: Some(query), subscription: Some(subscription), _client: client }
    }

    fn unmount(&mut self, cx: &mut Context<Self>) {
        self.subscription.take();
        self.query.take();
        cx.notify();
    }
}

impl Render for StatusView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let label = self.query.as_ref()
            .and_then(|q| q.read(cx).data.as_deref())
            .cloned()
            .unwrap_or_else(|| "Loading or unmounted".to_owned());
        div().child(label)
    }
}
```

In the application callback, create two independent views on that client:

```rust
let client = swr::gpui::client(cx);
let first = cx.new(|cx| StatusView::new(client.clone(), cx));
let second = cx.new(|cx| StatusView::new(client.clone(), cx));
first.update(cx, |view, cx| view.unmount(cx)); // second keeps watching.
```

Dropping a view releases its query and observer; explicit `unmount` does the
same while leaving the view entity readable. `query.revalidate()` refreshes
the shared key. Retaining only `query.state().clone()` keeps the last state
entity, not the watcher, subscription or polling. Queries also hold weak
client references: neither a query nor its state entity keeps the cache alive.
Reads default to `KeepRunning`; with `CancelWhenUnused`, only the last consumer
leaving cancels a pending read, not the first view's unmount.

The old `Query::new(&client, handle, cx)` entry point, which ignored its client
argument, is removed in 0.2. Use `Query::from_handle(handle, cx)` instead.

The two features are additive, but their `App`, `Entity`, `Task`, and `Context`
types are distinct. Renaming `gpui-pre` to `gpui` in Cargo doesn't change
package identity. Building both adapters together does not mean two platform
event loops can run in the same application. Each adapter disables its backend's
default features and only depends on its own distribution.

## Use a filesystem path as a key

`PathBuf` is not a built-in segmented key. Keep it for the loader and encode
its identity without `display()` or `to_string_lossy()`, which can collapse
distinct non-Unicode paths:

```rust
use std::path::PathBuf;
use swr::{IntoSegments, Segment};

#[derive(Clone)]
struct FileKey(PathBuf);

impl IntoSegments for FileKey {
    fn into_segments(self) -> Vec<Segment> {
        ("file", self.0.as_os_str().as_encoded_bytes()).into_segments()
    }
}

async fn load_file(FileKey(path): FileKey) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| e.to_string())
}

// In a view constructor, with a shared client and an owned PathBuf:
let handle = client.subscribe(FileKey(path), load_file, Default::default());
let query = Query::from_handle(handle, cx);
```

The bytes are lossless for process-local identity, not a portable serialized
path format. This small-file loader uses blocking I/O, as the host example
does; use an appropriate async or blocking-I/O executor for larger reads.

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
