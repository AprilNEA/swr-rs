use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr_core::{
    Instant, IntoSegments, QueryOptions, ReadPolicy, Resource, Runtime, RuntimeFuture, SwrClient,
};
use tokio::sync::{mpsc, oneshot};

use crate::common::{TestRuntime, client};
use crate::counting_fetcher;

struct Message;

impl Resource for Message {
    type Data = u32;
    type ReadError = ();

    fn segments(&self) -> impl IntoSegments {
        "messages"
    }
}

#[tokio::test(start_paused = true)]
async fn invalidation_does_not_renew_idle_entries() {
    let clients = [client(), client(), client()];
    let [exact, family, prefix] = clients.each_ref().map(|c| c.resource(Message));
    for message in [&exact, &family, &prefix] {
        message.set(42);
    }
    // Invalidate repeatedly up to t=280s, just before the default 300s GC.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_secs(70)).await;
        exact.invalidate();
        clients[1].invalidate_family::<Message>();
        clients[2].invalidate("messages");
        for message in [&exact, &family, &prefix] {
            assert_eq!(message.peek().unwrap().data.as_deref(), Some(&42));
        }
    }
    tokio::time::sleep(Duration::from_secs(21)).await;
    assert!(exact.peek().is_none());
    assert!(family.peek().is_none());
    assert!(prefix.peek().is_none());
}

#[tokio::test(start_paused = true)]
async fn cache_hit_but_not_invalidation_extends_idle_deadline() {
    let client = client();
    for id in 0..2_u64 {
        client.set::<_, u32, ()>(("messages", id), 42);
    }
    tokio::time::sleep(Duration::from_secs(200)).await;
    client.invalidate("messages");
    let key = ("messages", 1_u64);
    let hit = client
        .fetch(key, |_| async { Err::<u32, ()>(()) }, ReadPolicy::CacheOnly)
        .await
        .unwrap();
    assert_eq!(*hit, 42);
    tokio::time::sleep(Duration::from_secs(101)).await;
    assert!(client.peek::<_, u32, ()>(("messages", 0_u64)).is_none());
    assert!(client.peek::<_, u32, ()>(key).is_some());
    tokio::time::sleep(Duration::from_secs(200)).await;
    assert!(client.peek::<_, u32, ()>(key).is_none());
}

#[tokio::test(start_paused = true)]
async fn losing_one_gc_task_does_not_disable_idle_collection() {
    #[derive(Default)]
    struct DropFirst(AtomicU32);

    impl Runtime for DropFirst {
        fn now(&self) -> Instant {
            TestRuntime.now()
        }

        fn spawn(&self, task: RuntimeFuture) {
            if self.0.fetch_add(1, Ordering::Relaxed) != 0 {
                TestRuntime.spawn(task);
            }
        }

        fn sleep_until(&self, at: Instant) -> RuntimeFuture {
            TestRuntime.sleep_until(at)
        }
    }

    let runtime = Arc::new(DropFirst::default());
    let client = SwrClient::new(runtime.clone());
    client.set::<_, u32, ()>("first", 1);
    assert_eq!(runtime.0.load(Ordering::Relaxed), 1, "no recursive retry");
    tokio::time::sleep(Duration::from_secs(10)).await;
    client.set::<_, u32, ()>("later", 2);
    tokio::time::sleep(Duration::from_secs(291)).await;
    assert!(client.peek::<_, u32, ()>("first").is_none());
    assert!(client.peek::<_, u32, ()>("later").is_some());
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(client.stats().entries, 0);
    assert_eq!(client.stats().expirations, 2);
}

struct HoldFirst {
    first: mpsc::UnboundedSender<RuntimeFuture>,
    spawns: AtomicU32,
}

impl Runtime for HoldFirst {
    fn now(&self) -> Instant {
        TestRuntime.now()
    }

    fn spawn(&self, task: RuntimeFuture) {
        if self.spawns.fetch_add(1, Ordering::Relaxed) == 0 {
            self.first.send(task).unwrap();
        } else {
            TestRuntime.spawn(task);
        }
    }

    fn sleep_until(&self, at: Instant) -> RuntimeFuture {
        TestRuntime.sleep_until(at)
    }
}

fn poll_sleep(task: &mut RuntimeFuture) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(task.as_mut().poll(&mut cx).is_pending());
}

#[tokio::test(start_paused = true)]
async fn dropping_a_polled_refresh_respects_remaining_subscriptions() {
    for keep in [true, false] {
        let (first, mut tasks) = mpsc::unbounded_channel();
        let runtime = Arc::new(HoldFirst {
            first,
            spawns: AtomicU32::new(0),
        });
        let client = SwrClient::new(runtime.clone());
        let _pin = client.observe::<_, u32, String>("poll", QueryOptions::immutable());
        client.set::<_, u32, String>("poll", 0);
        let calls = Arc::new(AtomicU32::new(0));
        let poller = client.subscribe(
            "poll",
            counting_fetcher(&calls),
            QueryOptions {
                refresh_interval: Some(Duration::from_secs(2)),
                ..QueryOptions::immutable()
            },
        );
        let mut task = tasks.try_recv().unwrap();
        poll_sleep(&mut task);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        drop(task);
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 1);
        if !keep {
            drop(poller);
        }
        client.invalidate("unrelated");
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 1 + u32::from(keep));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(calls.load(Ordering::SeqCst), u32::from(keep));
    }
}

#[tokio::test(start_paused = true)]
async fn gc_recovers_if_dropped_on_either_side_of_a_reschedule() {
    for resumed in [true, false] {
        let (first, mut tasks) = mpsc::unbounded_channel();
        let runtime = Arc::new(HoldFirst {
            first,
            spawns: AtomicU32::new(0),
        });
        let client = SwrClient::new(runtime.clone());
        client.set::<_, u32, ()>("late", 1);
        let mut task = tasks.try_recv().unwrap();
        poll_sleep(&mut task);
        let early = client.observe::<_, u32, ()>(
            "early",
            QueryOptions {
                gc_time: Duration::from_secs(1),
                ..QueryOptions::immutable()
            },
        );
        client.set::<_, u32, ()>("early", 2);
        drop(early);
        if resumed {
            poll_sleep(&mut task);
        }
        drop(task);
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 1);
        client.invalidate("unrelated");
        assert_eq!(runtime.spawns.load(Ordering::Relaxed), 2);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(client.peek::<_, u32, ()>("early").is_none());
        assert!(client.peek::<_, u32, ()>("late").is_some());
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(client.stats().expirations, 2);
    }
}

struct TrackedTimers(mpsc::UnboundedSender<oneshot::Receiver<()>>);

impl Runtime for TrackedTimers {
    fn now(&self) -> Instant {
        TestRuntime.now()
    }

    fn spawn(&self, future: RuntimeFuture) {
        TestRuntime.spawn(future);
    }

    fn sleep_until(&self, _: Instant) -> RuntimeFuture {
        let (guard, dropped) = oneshot::channel();
        self.0.send(dropped).unwrap();
        Box::pin(async move {
            let _guard = guard;
            std::future::pending().await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn obsolete_sleeps_are_dropped_without_waiting_for_their_deadline() {
    let (tx, mut timers) = mpsc::unbounded_channel();
    let client = SwrClient::new(Arc::new(TrackedTimers(tx)));
    let observe = |client: &SwrClient, secs| {
        client.observe::<_, u32, String>(
            "k",
            QueryOptions {
                refresh_interval: Some(Duration::from_secs(secs)),
                ..QueryOptions::immutable()
            },
        )
    };
    tokio::time::timeout(Duration::from_secs(1), async {
        client.set::<_, u32, String>("k", 1);
        let gc = timers.recv().await.unwrap();
        let slow = observe(&client, 60);
        assert!(gc.await.is_err());
        let refresh = timers.recv().await.unwrap();
        let fast = observe(&client, 30);
        assert!(refresh.await.is_err());
        let faster = timers.recv().await.unwrap();
        drop((fast, slow));
        assert!(faster.await.is_err());
        let last_gc = timers.recv().await.unwrap();
        drop(client);
        assert!(last_gc.await.is_err());
        assert!(
            timers.is_empty(),
            "do not register an already revoked timer"
        );
    })
    .await
    .unwrap();
}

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
