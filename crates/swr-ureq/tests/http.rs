//! End-to-end tests against a minimal local HTTP server (raw TCP, canned
//! responses): the happy path through an swr client with caching, plus status
//! and decode error surfacing across the blocking bridge.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use swr::ReadPolicy;
use swr_core::Fetcher;
use swr_ureq::JsonFetcher;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, PartialEq, serde::Deserialize)]
struct User {
    id: u64,
    name: String,
}

type Responder = Arc<dyn Fn(&str) -> (u16, String) + Send + Sync>;

struct ServerGuard(tokio::task::JoinHandle<()>);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Serve canned responses; `respond` sees the full request head and returns
/// `(status, json_body)`. Returns the base URL and a connection counter
/// (`connection: close` makes connections equal upstream requests).
async fn serve(respond: Responder) -> (String, Arc<AtomicU32>, ServerGuard) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    let hits = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&hits);
    let server = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            counter.fetch_add(1, Ordering::SeqCst);
            let respond = Arc::clone(&respond);
            connections.spawn(async move {
                let mut head = Vec::new();
                let mut chunk = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => head.extend_from_slice(&chunk[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&head);
                let (status, body) = respond(&head);
                let reason = if status == 200 { "OK" } else { "NO" };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
            while connections.try_join_next().is_some() {}
        }
    });
    (base, hits, ServerGuard(server))
}

#[tokio::test]
async fn get_json_end_to_end_with_caching() {
    let (base, hits, _server) = serve(Arc::new(|head: &str| {
        assert!(
            head.starts_with("GET /users/1 "),
            "unexpected request: {head}"
        );
        (200, r#"{"id":1,"name":"ada"}"#.to_string())
    }))
    .await;

    let users: JsonFetcher<(&str, u64), User> =
        JsonFetcher::get(ureq::Agent::new_with_defaults(), move |(_, id)| {
            format!("{base}/users/{id}")
        });

    let client = swr::client();
    let user = client
        .fetch(
            ("user", 1u64),
            users.clone(),
            ReadPolicy::StaleWhileRevalidate,
        )
        .await
        .expect("fetch");
    assert_eq!(user.id, 1);
    assert_eq!(user.name, "ada");

    // A second read inside stale_time is served from the cache.
    let cached = client
        .fetch(("user", 1u64), users, ReadPolicy::StaleWhileRevalidate)
        .await
        .expect("cache hit");
    assert_eq!(*cached, *user);
    assert_eq!(hits.load(Ordering::SeqCst), 1, "one upstream request");
}

#[tokio::test]
async fn non_2xx_surfaces_as_a_status_error() {
    let (base, _, _server) = serve(Arc::new(|_head: &str| {
        (404, r#"{"error":"nope"}"#.to_string())
    }))
    .await;

    let users: JsonFetcher<u64, User> =
        JsonFetcher::get(ureq::Agent::new_with_defaults(), move |id| {
            format!("{base}/users/{id}")
        });
    let err = users.fetch(1).await.expect_err("404 is an error");
    assert!(
        matches!(err, ureq::Error::StatusCode(404)),
        "expected StatusCode(404), got {err:?}"
    );
}

#[tokio::test]
async fn invalid_json_surfaces_as_a_decode_error() {
    let (base, _, _server) = serve(Arc::new(|_head: &str| (200, "not json".to_string()))).await;

    let users: JsonFetcher<u64, User> =
        JsonFetcher::get(ureq::Agent::new_with_defaults(), move |id| {
            format!("{base}/users/{id}")
        });
    let err = users.fetch(1).await.expect_err("bad body is an error");
    assert!(
        matches!(err, ureq::Error::Json(_)),
        "expected Json decode error, got {err:?}"
    );
}

#[tokio::test]
async fn exchange_controls_method_and_headers() {
    let (base, _, _server) = serve(Arc::new(|head: &str| {
        assert!(head.starts_with("GET /items?id=7 "), "unexpected: {head}");
        assert!(head.contains("x-swr: on"), "missing header: {head}");
        (200, r#"{"id":7,"name":"widget"}"#.to_string())
    }))
    .await;

    let items: JsonFetcher<u64, User> =
        JsonFetcher::new(ureq::Agent::new_with_defaults(), move |agent, id| {
            agent
                .get(format!("{base}/items?id={id}"))
                .header("x-swr", "on")
                .call()?
                .body_mut()
                .read_json()
        });
    let item = items.fetch(7).await.expect("fetch");
    assert_eq!(item.name, "widget");
}

#[tokio::test]
async fn agent_controls_redirect_and_status_semantics() {
    for (status, status_errors) in [(302, true), (404, false)] {
        let (base, _, _server) = serve(Arc::new(move |_| (status, "7".to_owned()))).await;
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .max_redirects(0)
                .http_status_as_error(status_errors)
                .build(),
        );
        let fetcher: JsonFetcher<(), u32> = JsonFetcher::get(agent, move |_| base.clone());
        assert_eq!(fetcher.fetch(()).await.unwrap(), 7);
    }
}

#[tokio::test]
async fn default_json_limit_accepts_boundary_and_rejects_larger_body() {
    use std::io;
    use std::time::Duration;

    const LIMIT: usize = 10 * 1024 * 1024;
    // These are resource watchdogs, not assertions about parsing throughput.
    const WATCHDOG: Duration = Duration::from_secs(60);
    for size in [LIMIT, LIMIT + 1] {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let server = tokio::spawn(async move {
            let transfer = async {
                let (mut stream, _) = listener.accept().await?;
                let mut head = Vec::new();
                let mut chunk = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut chunk).await?;
                    if n == 0 {
                        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "request head"));
                    }
                    head.extend_from_slice(&chunk[..n]);
                }
                let response_head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                     content-length: {size}\r\nconnection: close\r\n\r\n"
                );
                stream.write_all(response_head.as_bytes()).await?;
                // Stream a JSON string of exactly size bytes, including quotes.
                // No full-sized body, clone, or combined response allocation.
                stream.write_all(b"\"").await?;
                let chunk = [b'x'; 16 * 1024];
                let mut remaining = size - 2;
                while remaining > 0 {
                    let n = remaining.min(chunk.len());
                    stream.write_all(&chunk[..n]).await?;
                    remaining -= n;
                }
                stream.write_all(b"\"").await?;
                stream.shutdown().await
            };
            let result = tokio::time::timeout(WATCHDOG, transfer)
                .await
                .unwrap_or_else(|_| panic!("loopback server stalled for {size}-byte body"));
            if let Err(error) = result {
                // The oversized response may be rejected before the last write.
                assert!(
                    size > LIMIT
                        && matches!(
                            error.kind(),
                            io::ErrorKind::BrokenPipe
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                        ),
                    "loopback server failed for {size}-byte body: {error}"
                );
            }
        });
        let mut server = ServerGuard(server);
        // Bound the actual blocking exchange; dropping an async timeout would
        // only stop waiting and leave the worker running. Allow slow debug/CI runs.
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_global(Some(WATCHDOG))
                .build(),
        );
        let fetcher: JsonFetcher<(), String> = JsonFetcher::get(agent, move |_| base.clone());
        let result = fetcher.fetch(()).await;
        (&mut server.0).await.unwrap_or_else(|error| {
            panic!("loopback server task failed for {size}-byte body: {error}")
        });
        if size == LIMIT {
            let body = result.unwrap_or_else(|error| {
                panic!("exactly {LIMIT} bytes must decode within the default limit: {error:?}")
            });
            assert_eq!(body.len(), LIMIT - 2);
        } else {
            assert!(
                matches!(&result, Err(ureq::Error::Json(error)) if error.to_string().contains("larger than request limit: 10485760")),
                "{size}-byte body must fail because of the default JSON limit: {:?}",
                result.as_ref().map(|body| body.len())
            );
        }
    }
}

#[tokio::test]
async fn supplied_agent_timeout_releases_connection_and_admission() {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    // Exercise both a stalled response head and a stalled response body.
    for send_head in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                head.extend_from_slice(&buf[..n]);
            }
            if send_head {
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
            // EOF proves the failed exchange released its connection.
            assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
            let _ = closed_tx.send(());
        });
        let _server = ServerGuard(server);
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_millis(100)))
                .build(),
        );
        let fetcher: JsonFetcher<(), u32> = JsonFetcher::get(agent, move |_| base.clone())
            .with_max_concurrency(NonZeroUsize::new(1).unwrap());
        let result = tokio::time::timeout(Duration::from_secs(3), fetcher.fetch(()))
            .await
            .unwrap();
        assert!(matches!(result, Err(ureq::Error::Timeout(_))), "{result:?}");
        tokio::time::timeout(Duration::from_secs(3), closed_rx)
            .await
            .unwrap()
            .unwrap();
        // The listener has been dropped. Another request must get a transport
        // error rather than remain blocked behind a leaked admission permit.
        assert!(
            tokio::time::timeout(Duration::from_secs(3), fetcher.fetch(()))
                .await
                .unwrap()
                .is_err()
        );
    }
}
