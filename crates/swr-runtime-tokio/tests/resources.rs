//! Contract tests against the public API and a real Tokio runtime.

use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use swr_core::{
    CacheWrite, IntoQueryKey, IntoSegments, QueryKey, QueryOptions, ReadPolicy, RemoteResource,
    Resource, RevalidateOutcome, SwrClient,
};
use swr_runtime_tokio::TokioRuntime;

fn client() -> SwrClient {
    SwrClient::new(Arc::new(TokioRuntime::current()))
}

#[derive(Clone)]
struct User(u64, u64);

impl Resource for User {
    type Data = String;
    type ReadError = &'static str;

    fn segments(&self) -> impl IntoSegments {
        ("name", self.0, self.1)
    }
}

impl RemoteResource for User {
    async fn load(self) -> Result<String, Self::ReadError> {
        Ok(format!("{}/{}", self.0, self.1))
    }
}

#[derive(Clone)]
struct Team(u64, u64);

impl Resource for Team {
    type Data = String;
    type ReadError = &'static str;

    fn segments(&self) -> impl IntoSegments {
        ("name", self.0, self.1)
    }
}

impl RemoteResource for Team {
    async fn load(self) -> Result<String, Self::ReadError> {
        Ok("team".into())
    }
}

#[tokio::test(start_paused = true)]
async fn exact_family_and_prefix_have_different_scopes() {
    let c = client();
    let user = c.resource(User(1, 7));
    let other_tenant = c.resource(User(2, 7));
    let team = c.resource(Team(1, 7));
    let raw = ("name", 1u64, 7u64);
    c.set::<_, String, &'static str>(raw, "raw".into());
    user.set("first".into());
    other_tenant.set("second".into());
    team.set("third".into());
    let policy = ReadPolicy::EnsureFresh;
    user.invalidate();
    assert_eq!(user.fetch(policy).await.unwrap().as_str(), "1/7");
    assert_eq!(other_tenant.fetch(policy).await.unwrap().as_str(), "second");
    assert_eq!(team.fetch(policy).await.unwrap().as_str(), "third");

    user.set("local".into());
    c.invalidate_family::<User>();
    assert_eq!(user.fetch(policy).await.unwrap().as_str(), "1/7");
    assert_eq!(other_tenant.fetch(policy).await.unwrap().as_str(), "2/7");
    assert_eq!(team.fetch(policy).await.unwrap().as_str(), "third");
    let load = |_| ready(Ok::<String, &'static str>("reload".into()));
    assert_eq!(c.fetch(raw, load, policy).await.unwrap().as_str(), "raw");

    user.set("again".into());
    c.invalidate("name");
    assert_eq!(team.fetch(policy).await.unwrap().as_str(), "team");
    assert_eq!(user.fetch(policy).await.unwrap().as_str(), "1/7");
    assert_eq!(c.fetch(raw, load, policy).await.unwrap().as_str(), "reload");
}

#[tokio::test(start_paused = true)]
async fn dynamic_keys_cannot_forge_type_or_resource_identity() {
    #[derive(Clone)]
    struct Wrong(QueryKey);
    impl IntoQueryKey<u32, ()> for Wrong {
        fn into_query_key(self) -> QueryKey {
            self.0
        }
    }

    let c = client();
    c.set::<_, String, ()>("k", "text".into());
    let wrong = Wrong(QueryKey::new::<String, ()>("k"));
    let h = c.observe(wrong.clone(), QueryOptions::default());
    assert!(h.snapshot().data.is_none());
    c.set(wrong.clone(), 7);
    assert_eq!(h.snapshot().data.as_deref(), Some(&7));
    assert_eq!(
        c.peek::<_, String, ()>("k").unwrap().data.unwrap().as_str(),
        "text"
    );
    assert_eq!(
        *c.fetch(wrong, |_| ready(Ok(0)), ReadPolicy::CacheOnly)
            .await
            .unwrap(),
        7
    );

    let user = c.resource(User(1, 7));
    user.set("original".into());
    let live = user.subscribe(Default::default());
    c.set(Wrong(live.key().clone()), 42);
    assert_eq!(live.snapshot().data.unwrap().as_str(), "original");
}

#[tokio::test(start_paused = true)]
async fn command_receipts_and_write_errors_do_not_select_the_cache_entry() {
    #[derive(Debug, PartialEq)]
    struct Revision(u32);
    #[derive(Debug, PartialEq)]
    struct Denied;
    let c = client();
    let user = c.resource(User(1, 7));
    let mut view = user.observe(Default::default());
    let receipt = user
        .mutate(Some("pending".into()), async {
            assert_eq!(view.snapshot().data.unwrap().as_str(), "pending");
            Ok::<_, Denied>((Revision(8), CacheWrite::Replace("confirmed".into())))
        })
        .await
        .unwrap();
    assert_eq!(receipt, Revision(8));
    view.changed().await.unwrap();
    let committed = view.snapshot().data.unwrap();
    assert_eq!(committed.as_str(), "confirmed");
    let result = user
        .mutate::<(), _>(Some("pending".into()), async { Err(Denied) })
        .await;
    assert_eq!(result, Err(Denied));
    user.mutate(Some("other".into()), async {
        Ok::<_, Denied>(((), CacheWrite::KeepCommitted))
    })
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&view.snapshot().data.unwrap(), &committed));
    assert!(view.snapshot().error.is_none());
    user.mutate(None, async {
        Ok::<_, Denied>(((), CacheWrite::Invalidate))
    })
    .await
    .unwrap();
    assert_eq!(
        user.fetch(ReadPolicy::EnsureFresh).await.unwrap().as_str(),
        "1/7"
    );
}

#[tokio::test(start_paused = true)]
async fn invalidate_while_writing_survives_population_and_refreshes_the_live_query() {
    let c = client();
    let user = c.resource(User(1, 7));
    user.set("original".into());
    let mut live = user.subscribe(Default::default());
    user.mutate(None, async {
        user.invalidate();
        assert!(!live.snapshot().is_validating);
        Ok::<_, ()>(((), CacheWrite::Replace("intermediate".into())))
    })
    .await
    .unwrap();
    assert!(live.snapshot().is_validating);
    tokio::time::timeout(Duration::from_secs(1), async {
        while live.snapshot().is_validating {
            live.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(live.snapshot().data.unwrap().as_str(), "1/7");
}

#[tokio::test(start_paused = true)]
async fn peek_neither_creates_an_entry_nor_extends_gc() {
    let c = SwrClient::builder()
        .default_options(QueryOptions {
            gc_time: Duration::from_secs(10),
            ..QueryOptions::default()
        })
        .build(Arc::new(TokioRuntime::current()));
    let user = c.resource(User(1, 7));
    assert!(user.peek().is_none());
    assert!(user.peek().is_none());
    user.set("temporary".into());
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(user.peek().is_some());
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(user.peek().is_none());
}

#[tokio::test(start_paused = true)]
async fn cache_only_does_not_redirect_the_registered_fetcher() {
    let c = client();
    c.set::<_, u32, ()>("k", 0);
    let mut handle = c.subscribe("k", |_| ready(Ok::<_, ()>(1u32)), QueryOptions::default());
    let cached = c
        .fetch("k", |_| ready(Ok::<_, ()>(2u32)), ReadPolicy::CacheOnly)
        .await
        .unwrap();
    assert_eq!(*cached, 0);
    handle.revalidate();
    tokio::time::timeout(Duration::from_secs(1), async {
        while handle.snapshot().is_validating {
            handle.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(handle.snapshot().data.as_deref(), Some(&1));
}

#[tokio::test(start_paused = true)]
async fn authoritative_replacement_supersedes_an_earlier_invalidation() {
    let c = client();
    let user = c.resource(User(1, 7));
    user.set("before".into());
    user.invalidate();
    user.mutate(None, async {
        Ok::<_, ()>(((), CacheWrite::Replace("after".into())))
    })
    .await
    .unwrap();
    assert_eq!(
        user.fetch(ReadPolicy::EnsureFresh).await.unwrap().as_str(),
        "after"
    );
}

#[tokio::test(start_paused = true)]
async fn local_resource_needs_neither_a_loader_nor_clone() {
    struct Draft;
    struct Contents(String);
    impl Resource for Draft {
        type Data = Contents;
        type ReadError = std::convert::Infallible;
        fn segments(&self) -> impl IntoSegments {
            "draft"
        }
    }
    let c = client();
    let draft = c.resource(Draft);
    let view = draft.observe(Default::default());
    draft.set(Contents("local".to_owned()));
    let failed = draft
        .mutate::<(), _>(None, async { Err("write failed") })
        .await;
    assert_eq!(failed, Err("write failed"));
    assert_eq!(view.snapshot().data.unwrap().0, "local");
    assert!(view.snapshot().error.is_none());
}

#[tokio::test(start_paused = true)]
async fn refresh_capability_is_weak_and_bound_to_the_originating_client() {
    let c = client();
    let other = client();
    let weak = c.downgrade();
    let refresh = {
        let user = c.resource(User(1, 7));
        assert_eq!(user.revalidate(), RevalidateOutcome::NoEntry);
        assert!(user.peek().is_none());
        user.set("local".into());
        assert_eq!(user.revalidate(), RevalidateOutcome::NoFetcher);
        let handle = user.subscribe(QueryOptions {
            gc_time: Duration::from_secs(10),
            ..QueryOptions::default()
        });
        let refresh = handle.revalidator();
        assert_eq!(refresh.key(), handle.key());
        refresh
    };
    other.resource(User(1, 7)).set("other".into());
    assert_eq!(refresh.revalidate(), RevalidateOutcome::Started);
    assert_eq!(
        c.resource(User(1, 7)).revalidate(),
        RevalidateOutcome::AlreadyInFlight
    );
    assert!(c.resource(User(1, 7)).peek().unwrap().is_validating);
    assert!(!other.resource(User(1, 7)).peek().unwrap().is_validating);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        c.resource(User(1, 7))
            .peek()
            .unwrap()
            .data
            .as_deref()
            .map(String::as_str),
        Some("1/7")
    );
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(
        c.resource(User(1, 7)).peek().is_none(),
        "refresh capability prevented GC"
    );
    assert_eq!(refresh.revalidate(), RevalidateOutcome::NoEntry);
    assert!(
        c.resource(User(1, 7)).peek().is_none(),
        "refresh recreated a collected entry"
    );
    drop(c);
    assert!(weak.upgrade().is_none());
    assert_eq!(refresh.revalidate(), RevalidateOutcome::ClientGone);
}
