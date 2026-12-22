use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{FetchError, ReadPolicy, Retry, RetryPolicy};

use crate::common::{TestRuntime, client};

/// The Retry combinator recovers from transient errors with
/// exponential backoff before the flight commits.
#[tokio::test(start_paused = true)]
async fn retry_recovers_from_transient_errors() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));
    let flaky = {
        let calls = Arc::clone(&calls);
        move |_key: &'static str| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 2 {
                    Err("transient".to_string())
                } else {
                    Ok::<u32, String>(7)
                }
            }
        }
    };
    let fetcher = Retry::new(
        Arc::new(TestRuntime),
        flaky,
        RetryPolicy {
            interval: Duration::from_secs(1),
            max_retries: Some(3),
        },
    );

    let started = tokio::time::Instant::now();
    let value = client
        .fetch("k", fetcher, ReadPolicy::EnsureFresh)
        .await
        .expect("recovered after retries");
    assert_eq!(*value, 7);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "initial try plus two retries"
    );
    // Backoff: 1s << 1 = 2s, then 1s << 2 = 4s.
    assert!(
        started.elapsed() >= Duration::from_secs(6),
        "backoff delays applied"
    );
}

/// Exhausted retries surface the last error through the normal path.
#[tokio::test(start_paused = true)]
async fn retry_exhausts_and_surfaces_the_error() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));
    let failing = {
        let calls = Arc::clone(&calls);
        move |_key: &'static str| {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<u32, String>("boom".to_string()))
        }
    };
    let fetcher = Retry::new(
        Arc::new(TestRuntime),
        failing,
        RetryPolicy {
            interval: Duration::from_millis(10),
            max_retries: Some(2),
        },
    );

    let result = client.fetch("k", fetcher, ReadPolicy::EnsureFresh).await;
    match result {
        Err(FetchError::Fetch(error)) => assert_eq!(error.as_str(), "boom"),
        other => panic!("expected fetch error, got {other:?}"),
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "initial try plus two retries"
    );
}

/// `retry_if` short-circuits non-retryable errors (SWR skips 404 the
/// same way).
#[tokio::test(start_paused = true)]
async fn retry_if_skips_non_retryable_errors() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));
    let failing = {
        let calls = Arc::clone(&calls);
        move |_key: &'static str| {
            calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<u32, String>("fatal".to_string()))
        }
    };
    let fetcher = Retry::new(Arc::new(TestRuntime), failing, RetryPolicy::default())
        .retry_if(|error: &String| error != "fatal");

    let result = client.fetch("k", fetcher, ReadPolicy::EnsureFresh).await;
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no retry for fatal errors");
}

#[tokio::test(start_paused = true)]
async fn unrepresentable_backoff_returns_the_error_and_releases_the_key() {
    let client = client();
    let retry = Retry::new(
        Arc::new(TestRuntime),
        |_| async { Err::<u32, _>("retry later") },
        RetryPolicy {
            interval: Duration::MAX,
            max_retries: Some(1),
        },
    );
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        client.fetch("k", retry, ReadPolicy::EnsureFresh),
    )
    .await
    .unwrap();
    assert!(matches!(result,Err(FetchError::Fetch(e)) if *e=="retry later"));
    assert!(
        !client
            .peek::<_, u32, &'static str>("k")
            .unwrap()
            .is_validating
    );
    let next = client
        .fetch(
            "k",
            |_| async { Ok::<u32, &'static str>(3) },
            ReadPolicy::EnsureFresh,
        )
        .await
        .unwrap();
    assert_eq!(*next, 3);
}
