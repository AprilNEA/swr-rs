//! Real loopback HTTP regressions with bounded waits and owned server tasks.
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use swr::{CancellationPolicy, QueryOptions, ReadPolicy};
use swr_core::Fetcher;
use swr_reqwest::{BoundedJsonError, JsonFetcher};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

#[derive(Debug, PartialEq, serde::Deserialize)]
struct User {
    id: u64,
    name: String,
}

async fn deadline<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("test deadline")
}

struct Server {
    base: String,
    hits: Arc<AtomicU32>,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn head(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut buf = [0; 1024];
    while !bytes.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf).await.expect("request read");
        assert!(n > 0, "request closed before headers");
        bytes.extend_from_slice(&buf[..n]);
        assert!(bytes.len() < 64 * 1024, "request header bound");
    }
    String::from_utf8(bytes).expect("request UTF-8")
}

fn response(status: u16, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} Test\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

type Responder = Arc<dyn Fn(&str) -> String + Send + Sync>;
async fn serve(respond: Responder) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let base = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicU32::new(0));
    let counter = hits.clone();
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (mut stream, _) = result.expect("accept");
                    counter.fetch_add(1, Ordering::SeqCst);
                    let respond = respond.clone();
                    connections.spawn(async move {
                        let request = head(&mut stream).await;
                        stream.write_all(respond(&request).as_bytes()).await.expect("response");
                        stream.shutdown().await.expect("shutdown");
                    });
                }
                Some(result) = connections.join_next(), if !connections.is_empty() => {
                    result.expect("connection task");
                }
            }
        }
    });
    Server { base, hits, task }
}

fn users(base: String, http: reqwest::Client) -> JsonFetcher<(u64,), User> {
    JsonFetcher::get(http, move |(id,)| format!("{base}/users/{id}"))
}

#[tokio::test]
async fn get_json_end_to_end_with_caching() {
    deadline(async {
        let server = serve(Arc::new(|request| {
            assert!(request.starts_with("GET /users/1 "));
            response(200, r#"{"id":1,"name":"ada"}"#)
        }))
        .await;
        let fetcher = users(server.base.clone(), reqwest::Client::new());
        let client = swr::client();
        let user = client
            .fetch((1u64,), fetcher.clone(), ReadPolicy::StaleWhileRevalidate)
            .await
            .unwrap();
        assert_eq!(user.name, "ada");
        let cached = client
            .fetch((1u64,), fetcher, ReadPolicy::StaleWhileRevalidate)
            .await
            .unwrap();
        assert_eq!(*cached, *user);
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn status_errors_are_4xx_and_5xx_not_all_non_2xx() {
    deadline(async {
        for status in [404, 503] {
            let server = serve(Arc::new(move |_| response(status, "{}"))).await;
            let error = users(server.base.clone(), reqwest::Client::new())
                .fetch((1,))
                .await
                .unwrap_err();
            assert_eq!(error.status().unwrap().as_u16(), status);
            let error = users(server.base.clone(), reqwest::Client::new())
                .with_body_limit(0)
                .fetch((1,))
                .await
                .unwrap_err();
            assert!(matches!(error, BoundedJsonError::Http(_)));
            assert!(error.source().is_some());
        }
        let server = serve(Arc::new(|_| response(302, r#"{"id":1,"name":"redirect"}"#))).await;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let fetcher = users(server.base.clone(), http);
        assert_eq!(fetcher.fetch((1,)).await.unwrap().name, "redirect");
        assert_eq!(
            fetcher.with_body_limit(100).fetch((1,)).await.unwrap().name,
            "redirect"
        );
    })
    .await;
}

#[tokio::test]
async fn invalid_json_retains_decode_sources() {
    deadline(async {
        let server = serve(Arc::new(|_| response(200, "not json"))).await;
        let fetcher = users(server.base.clone(), reqwest::Client::new());
        assert!(fetcher.fetch((1,)).await.unwrap_err().is_decode());
        let error = fetcher.with_body_limit(100).fetch((1,)).await.unwrap_err();
        assert!(matches!(error, BoundedJsonError::Decode(_)));
        assert!(error.source().is_some());
    })
    .await;
}

#[tokio::test]
async fn request_builder_controls_method_and_headers() {
    deadline(async {
        let server = serve(Arc::new(|request| {
            assert!(request.starts_with("GET /items?id=7 "));
            assert!(request.contains("x-swr: on"));
            response(200, r#"{"id":7,"name":"widget"}"#)
        }))
        .await;
        let base = server.base.clone();
        let fetcher: JsonFetcher<u64, User> =
            JsonFetcher::request(reqwest::Client::new(), move |http, id| {
                http.get(format!("{base}/items?id={id}"))
                    .header("x-swr", "on")
            });
        assert_eq!(fetcher.fetch(7).await.unwrap().name, "widget");
    })
    .await;
}

#[tokio::test]
async fn bounded_body_boundaries_and_chunked_without_content_length() {
    deadline(async {
        let body = r#"{"id":1,"name":"ada"}"#;
        for chunked in [false, true] {
            let server = serve(Arc::new(move |_| {
                if chunked {
                    // Two wire chunks, no Content-Length. Transport may coalesce them.
                    format!("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n", &body[..5], body.len()-5, &body[5..])
                } else { response(200, body) }
            })).await;
            let fetcher = users(server.base.clone(), reqwest::Client::new());
            assert_eq!(fetcher.clone().with_body_limit(body.len()).fetch((1,)).await.unwrap().name, "ada");
            assert!(fetcher.clone().with_body_limit(body.len()+1).fetch((1,)).await.is_ok());
            for limit in [0, body.len()-1] {
                let error = fetcher.clone().with_body_limit(limit).fetch((1,)).await.unwrap_err();
                assert!(matches!(error, BoundedJsonError::BodyTooLarge { max_bytes } if max_bytes == limit));
                assert!(error.source().is_none());
            }
        }
        let server = serve(Arc::new(|_| response(200, ""))).await;
        assert!(matches!(users(server.base.clone(), reqwest::Client::new()).with_body_limit(0).fetch((1,)).await.unwrap_err(), BoundedJsonError::Decode(_)));
    }).await;
}

#[tokio::test]
async fn truncated_body_finishes_validation_and_can_retry() {
    deadline(async {
        let server = serve(Arc::new(|_| {
            "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{".into()
        }))
        .await;
        let fetcher = users(server.base.clone(), reqwest::Client::new());
        let client = swr::client();
        let mut query = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
        while query.snapshot().is_validating {
            query.changed().await.unwrap();
        }
        assert!(query.snapshot().error.is_some());
        assert!(query.snapshot().data.is_none());
        let error = fetcher.with_body_limit(100).fetch((1,)).await.unwrap_err();
        assert!(matches!(error, BoundedJsonError::Http(_)));
        assert!(error.source().is_some());
        drop(query);
        let mut retry = client.subscribe(
            (1u64,),
            users(server.base.clone(), reqwest::Client::new()),
            QueryOptions::default(),
        );
        while retry.snapshot().is_validating {
            retry.changed().await.unwrap();
        }
        assert!(retry.snapshot().error.is_some());
    })
    .await;
}

#[tokio::test]
async fn stalled_body_timeout_finishes_validation() {
    deadline(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            head(&mut stream).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{")
                .await
                .unwrap();
            let mut buf = [0; 1];
            assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
        });
        let mut server = Server {
            base,
            hits: Arc::new(AtomicU32::new(0)),
            task,
        };
        let http = reqwest::Client::builder()
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let client = swr::client();
        let mut query = client.subscribe(
            (1u64,),
            users(server.base.clone(), http),
            QueryOptions::default(),
        );
        while query.snapshot().is_validating {
            query.changed().await.unwrap();
        }
        assert!(query.snapshot().error.unwrap().is_timeout());
        (&mut server.task).await.expect("server observed EOF");
    })
    .await;
}

#[tokio::test]
async fn shared_last_consumer_cancels_connection_and_resubscription_is_clean() {
    deadline(async {
        for send_headers in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let (ready_tx, ready_rx) = oneshot::channel();
            let (closed_tx, mut closed_rx) = oneshot::channel();
            let task = tokio::spawn(async move {
                let (mut old, _) = listener.accept().await.unwrap();
                head(&mut old).await;
                if send_headers {
                    // Keep-alive framing: cancellation must release an incomplete body.
                    old.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\nconnection: keep-alive\r\n\r\n{").await.unwrap();
                }
                ready_tx.send(()).unwrap();
                let mut buf = [0; 1];
                assert_eq!(old.read(&mut buf).await.unwrap(), 0, "cancel closes old connection");
                closed_tx.send(()).unwrap();
                let (mut new, _) = listener.accept().await.unwrap();
                head(&mut new).await;
                new.write_all(response(200, r#"{"id":2,"name":"new"}"#).as_bytes()).await.unwrap();
                new.shutdown().await.unwrap();
            });
            let server = Server { base, hits: Arc::new(AtomicU32::new(0)), task };
            let client = swr::SwrClient::builder().cancellation_policy(CancellationPolicy::CancelWhenUnused).build(swr::default_runtime());
            let fetcher = users(server.base.clone(), reqwest::Client::new());
            let first = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
            let second = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
            ready_rx.await.unwrap();
            drop(first);
            for _ in 0..8 { tokio::task::yield_now().await; }
            assert!(matches!(closed_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            assert!(second.snapshot().is_validating);
            drop(second);
            // Reattach immediately, before waiting for old network cleanup.
            let mut new = client.subscribe((1u64,), fetcher, QueryOptions::default());
            closed_rx.await.unwrap();
            while new.snapshot().is_validating { new.changed().await.unwrap(); }
            assert!(new.snapshot().error.is_none());
            assert_eq!(new.snapshot().data.unwrap().id, 2);
            assert!(!client.peek::<_, User, reqwest::Error>((1u64,)).unwrap().is_validating);
            deadline(async { while !server.task.is_finished() { tokio::task::yield_now().await; } }).await;
        }
    }).await;
}

#[tokio::test]
async fn bounded_unfinished_chunk_stream_exits_and_clears_validation() {
    deadline(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            head(&mut stream).await;
            // No terminating zero chunk: rejecting a body must not wait for EOF.
            stream.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: keep-alive\r\n\r\n4\r\n1234\r\n").await.unwrap();
            let mut buf = [0; 1];
            assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
        });
        let mut server = Server { base, hits: Arc::new(AtomicU32::new(0)), task };
        let fetcher = users(server.base.clone(), reqwest::Client::new()).with_body_limit(3);
        let client = swr::client();
        let mut query = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
        while query.snapshot().is_validating { query.changed().await.unwrap(); }
        assert!(matches!(query.snapshot().error.as_deref(), Some(BoundedJsonError::BodyTooLarge { max_bytes: 3 })));
        assert!(query.snapshot().data.is_none());
        (&mut server.task).await.expect("server finished without panic");
    }).await;
}

#[tokio::test]
async fn default_policy_keeps_http_read_running_after_last_unsubscribe() {
    deadline(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (ready_tx, ready_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            head(&mut stream).await;
            ready_tx.send(()).unwrap();
            release_rx.await.unwrap();
            stream
                .write_all(response(200, r#"{"id":9,"name":"kept"}"#).as_bytes())
                .await
                .unwrap();
            stream.shutdown().await.unwrap();
        });
        let mut server = Server {
            base,
            hits: Arc::new(AtomicU32::new(0)),
            task,
        };
        let client = swr::client();
        let fetcher = users(server.base.clone(), reqwest::Client::new());
        let first = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
        let second = client.subscribe((1u64,), fetcher.clone(), QueryOptions::default());
        ready_rx.await.unwrap();
        drop(first);
        assert!(second.snapshot().is_validating);
        drop(second);
        assert!(
            client
                .peek::<_, User, reqwest::Error>((1u64,))
                .unwrap()
                .is_validating
        );
        release_tx.send(()).unwrap();
        let mut reattached = client.subscribe((1u64,), fetcher, QueryOptions::default());
        while reattached.snapshot().is_validating {
            reattached.changed().await.unwrap();
        }
        assert_eq!(reattached.snapshot().data.unwrap().id, 9);
        assert!(reattached.snapshot().error.is_none());
        (&mut server.task)
            .await
            .expect("server finished without panic");
    })
    .await;
}

#[test]
fn bounded_clone_does_not_require_key_or_output_clone() {
    struct NonCloneKey;
    let fetcher: JsonFetcher<NonCloneKey, User> =
        JsonFetcher::get(reqwest::Client::new(), |_| "http://127.0.0.1/".into());
    let bounded = fetcher.with_body_limit(10);
    let _ = bounded.clone();
}
