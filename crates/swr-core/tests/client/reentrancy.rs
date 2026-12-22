use std::sync::{Arc, mpsc};
use std::time::Duration;

use swr_core::{QueryOptions, WeakSwrClient};

use crate::common::client;

// A synchronous deadlock also blocks a Tokio timeout on the same thread.
fn bounded(test: impl Future<Output = ()> + Send + 'static) {
    let (done, wait) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(test);
        done.send(()).unwrap();
    });
    if let Err(mpsc::RecvTimeoutError::Timeout) = wait.recv_timeout(Duration::from_secs(5)) {
        panic!("user code blocked while re-entering the cache");
    }
    thread.join().unwrap();
}

#[test]
fn replacing_or_collecting_a_loader_can_unsubscribe_another_key() {
    bounded(async {
        for replace in [true, false] {
            let client = client();
            client.set::<_, u32, String>("a", 1);
            let b = Arc::new(client.observe::<_, u32, String>("b", QueryOptions::default()));
            let weak = Arc::downgrade(&b);
            let opts = QueryOptions {
                gc_time: Duration::from_secs(1),
                ..QueryOptions::immutable()
            };
            let a = client.subscribe(
                "a",
                move |_| {
                    let _keep_alive = &b;
                    std::future::ready(Ok::<u32, String>(1))
                },
                opts.clone(),
            );
            assert!(weak.upgrade().is_some());
            if replace {
                let _new = client.subscribe("a", |_| async { Ok::<u32, String>(2) }, opts);
                assert_eq!(a.snapshot().data.as_deref(), Some(&1));
            } else {
                drop(a);
                tokio::time::sleep(Duration::from_secs(2)).await;
                assert!(client.peek::<_, u32, String>("a").is_none());
            }
            assert!(weak.upgrade().is_none(), "the last owner must be released");
        }
    });
}

struct WriteBack(WeakSwrClient);

impl Drop for WriteBack {
    fn drop(&mut self) {
        if let Some(client) = self.0.upgrade() {
            client.set::<_, Option<Self>, String>("k", None);
        }
    }
}

#[test]
fn capacity_eviction_drops_values_after_unlocking() {
    bounded(async {
        let client = swr_core::SwrClient::builder()
            .max_idle_entries(1)
            .build(Arc::new(crate::common::TestRuntime));
        client.set::<_, _, String>("old", Some(WriteBack(client.downgrade())));
        client.set::<_, u32, String>("next", 3);
        // Dropping old writes k, which evicts next. Both dispatches completed.
        assert_eq!(client.stats().evictions, 2);
        assert!(client.peek::<_, Option<WriteBack>, String>("k").is_some());
    });
}

#[test]
fn replacing_a_value_allows_a_newer_write_from_its_destructor() {
    bounded(async {
        let client = client();
        let handle = client.observe::<_, Option<WriteBack>, String>("k", QueryOptions::default());
        client.set::<_, _, String>("k", Some(WriteBack(client.downgrade())));
        assert!(handle.snapshot().data.unwrap().is_some());
        client.set::<_, _, String>("k", Some(WriteBack(client.downgrade())));
        assert!(handle.snapshot().data.unwrap().is_none());
        assert!(
            client
                .peek::<_, Option<WriteBack>, String>("k")
                .unwrap()
                .data
                .unwrap()
                .is_none()
        );
    });
}

struct Compared {
    n: u32,
    on_compare: Option<Box<dyn Fn() + Send + Sync>>,
}
impl Compared {
    fn plain(n: u32) -> Self {
        Self {
            n,
            on_compare: None,
        }
    }
}
impl PartialEq for Compared {
    fn eq(&self, other: &Self) -> bool {
        if let Some(f) = &self.on_compare {
            f();
        }
        self.n == other.n
    }
}

#[test]
fn equality_can_read_the_same_entry_and_reuse_its_allocation() {
    bounded(async {
        let client = client();
        let weak = client.downgrade();
        let old = Compared {
            n: 7,
            on_compare: Some(Box::new(move || {
                let state = weak
                    .upgrade()
                    .unwrap()
                    .peek::<_, Compared, ()>("eq")
                    .unwrap();
                assert!(state.is_validating);
                assert_eq!(state.data.unwrap().n, 7);
            })),
        };
        client.set::<_, _, ()>("eq", old);
        let mut handle = client.subscribe_eq(
            "eq",
            |_| async { Ok::<_, ()>(Compared::plain(7)) },
            QueryOptions::immutable(),
        );
        let before = handle.snapshot();
        tokio::time::advance(Duration::from_secs(1)).await;
        handle.revalidate();
        while handle.snapshot().is_validating {
            handle.changed().await.unwrap();
        }
        let after = handle.snapshot();
        assert!(after.updated_at > before.updated_at);
        assert!(Arc::ptr_eq(&before.data.unwrap(), &after.data.unwrap()));
    });
}

#[test]
fn reentrant_write_wins_even_if_the_old_value_compares_equal() {
    bounded(async {
        let client = client();
        let weak = client.downgrade();
        let old = Compared {
            n: 1,
            on_compare: Some(Box::new(move || {
                weak.upgrade()
                    .unwrap()
                    .set::<_, _, ()>("eq", Compared::plain(9));
            })),
        };
        client.set::<_, _, ()>("eq", old);
        client.invalidate("eq");
        let value = client
            .fetch_eq(
                "eq",
                |_| async { Ok::<_, ()>(Compared::plain(1)) },
                swr_core::ReadPolicy::EnsureFresh,
            )
            .await
            .unwrap();
        assert_eq!(value.n, 9);
        assert_eq!(
            client
                .peek::<_, Compared, ()>("eq")
                .unwrap()
                .data
                .unwrap()
                .n,
            9
        );
    });
}

#[test]
fn panicking_equality_does_not_leave_an_unfinishable_read() {
    bounded(async {
        let client = client();
        let old = Compared {
            n: 1,
            on_compare: Some(Box::new(|| panic!("user comparator"))),
        };
        client.set::<_, _, ()>("eq", old);
        client.invalidate("eq");
        let result = client
            .fetch_eq(
                "eq",
                |_| async { Ok::<_, ()>(Compared::plain(2)) },
                swr_core::ReadPolicy::EnsureFresh,
            )
            .await;
        assert!(matches!(result, Err(swr_core::FetchError::Interrupted)));
        let state = client.peek::<_, Compared, ()>("eq").unwrap();
        assert!(!state.is_validating && state.error.is_none());
        assert_eq!(state.data.unwrap().n, 1);
        client.set::<_, _, ()>("eq", Compared::plain(3));
        client.invalidate("eq");
        let next = client
            .fetch_eq(
                "eq",
                |_| async { Ok::<_, ()>(Compared::plain(4)) },
                swr_core::ReadPolicy::EnsureFresh,
            )
            .await
            .unwrap();
        assert_eq!(next.n, 4);
    });
}
