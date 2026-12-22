//! Public client behavior on a deterministic clock.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use swr_core::QueryHandle;

mod common;

mod client {
    mod capacity;
    mod mutations;
    mod reads;
    mod reentrancy;
    mod retry;
    mod subscriptions;
    mod timers;
}

/// Counter-based fetcher: returns 1, 2, 3, ... per call.
fn counting_fetcher(
    calls: &Arc<AtomicU32>,
) -> impl Fn(&'static str) -> std::future::Ready<Result<u32, String>> + use<> {
    let calls = Arc::clone(calls);
    move |_key| std::future::ready(Ok(calls.fetch_add(1, Ordering::SeqCst) + 1))
}

async fn wait_for(handle: &mut QueryHandle<u32, String>, want: u32) {
    loop {
        if handle.snapshot().data.as_deref() == Some(&want) {
            return;
        }
        handle.changed().await.expect("channel open");
    }
}
