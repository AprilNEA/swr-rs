use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{QueryOptions, SwrClient};

use crate::common::{TestRuntime, client};
use crate::counting_fetcher;

#[tokio::test(start_paused = true)]
async fn old_gc_timer_does_not_collect_recreated_entry() {
    let client = SwrClient::builder()
        .default_options(QueryOptions {
            gc_time: Duration::from_secs(30),
            ..QueryOptions::default()
        })
        .build(Arc::new(TestRuntime));

    client.set::<_, u32, String>("k", 1);
    drop(client.observe::<_, u32, String>(
        "k",
        QueryOptions {
            gc_time: Duration::from_secs(1),
            ..QueryOptions::default()
        },
    ));

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(client.peek::<_, u32, String>("k").is_none());

    tokio::time::sleep(Duration::from_secs(18)).await;
    client.set::<_, u32, String>("k", 2);

    // The original entry's default GC timer expires at t=30.
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(
        client
            .peek::<_, u32, String>("k")
            .and_then(|state| state.data)
            .as_deref(),
        Some(&2),
        "the recreated entry must survive the old GC deadline"
    );

    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(
        client.peek::<_, u32, String>("k").is_none(),
        "the recreated entry must still expire after its own GC deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn old_refresh_timer_does_not_refresh_recreated_entry() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));

    client.set::<_, u32, String>("k", 1);
    drop(client.observe::<_, u32, String>(
        "k",
        QueryOptions {
            gc_time: Duration::from_secs(1),
            refresh_interval: Some(Duration::from_secs(30)),
            ..QueryOptions::immutable()
        },
    ));

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(client.peek::<_, u32, String>("k").is_none());

    client.set::<_, u32, String>("k", 2);
    let handle = client.subscribe(
        "k",
        counting_fetcher(&calls),
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(300)),
            ..QueryOptions::immutable()
        },
    );

    // The old timer is due at t=30; the replacement is due at t=302.
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the old refresh timer must not start a request"
    );
    assert_eq!(handle.snapshot().data.as_deref(), Some(&2));

    tokio::time::sleep(Duration::from_secs(270)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(handle.snapshot().data.as_deref(), Some(&1));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the replacement refresh timer must still start a request"
    );
}

#[tokio::test(start_paused = true)]
async fn removing_only_polling_subscriber_stops_refresh() {
    let client = client();
    let calls = Arc::new(AtomicU32::new(0));

    client.set::<_, u32, String>("k", 1);
    let polling = client.observe::<_, u32, String>(
        "k",
        QueryOptions {
            refresh_interval: Some(Duration::from_secs(5)),
            ..QueryOptions::immutable()
        },
    );
    let immutable = client.subscribe("k", counting_fetcher(&calls), QueryOptions::immutable());

    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(polling);

    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the remaining immutable subscriber must not inherit the old refresh timer"
    );

    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(immutable.snapshot().data.as_deref(), Some(&1));
}
