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
        panic!("destructor blocked while re-entering the cache");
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
