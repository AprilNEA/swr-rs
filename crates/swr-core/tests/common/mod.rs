//! Tokio's paused clock drives both the cache and the test.

use std::sync::Arc;

use swr_core::{Instant, Runtime, RuntimeFuture, SwrClient};

pub struct TestRuntime;

impl Runtime for TestRuntime {
    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    fn spawn(&self, future: RuntimeFuture) {
        tokio::spawn(future);
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        Box::pin(async move {
            tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
        })
    }
}

pub fn client() -> SwrClient {
    SwrClient::new(Arc::new(TestRuntime))
}
