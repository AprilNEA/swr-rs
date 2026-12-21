//! Run with: `cargo run -p swr --example quickstart`

use swr::{CacheWrite, IntoSegments, ReadPolicy, RemoteResource, Resource};

#[derive(Clone)]
struct UserName {
    tenant: u64,
    id: u64,
}

impl Resource for UserName {
    type Data = String;
    type ReadError = std::io::Error;

    fn segments(&self) -> impl IntoSegments {
        ("user", self.tenant, self.id)
    }
}

impl RemoteResource for UserName {
    async fn load(self) -> Result<String, Self::ReadError> {
        Ok(format!("user-{}", self.id))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let client = swr::client();
    let user = client.resource(UserName { tenant: 3, id: 1 });
    let name = user.fetch(ReadPolicy::StaleWhileRevalidate).await.unwrap();
    println!("fetched: {name}");

    let view = user.observe(Default::default());
    let revision = user
        .mutate(Some("renaming…".to_owned()), async {
            assert_eq!(view.snapshot().data.as_deref().unwrap(), "renaming…");
            // The command returns a revision number; only the name is cached.
            Ok::<_, &'static str>((42u64, CacheWrite::Replace("April".to_owned())))
        })
        .await
        .unwrap();
    let cached = user.peek().unwrap().data.unwrap();
    assert_eq!(cached.as_str(), "April");
    println!("cached: {cached} (revision {revision})");
}
