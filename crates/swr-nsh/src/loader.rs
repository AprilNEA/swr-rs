use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use nsh_core::prelude::spawn;
use swr_core::{Fetcher, MaybeSend, MaybeSync};
use tokio::sync::{mpsc, oneshot};

/// Make a cloneable SWR fetcher that constructs and polls `load` under the
/// current NSH owner, even when SWR calls it from Tokio or `spawn_local`.
///
/// Create this **once in the shared owner**, not in a view's subscription
/// effect. Capture context in the component body. `load` can be non-`Send`
/// on both platforms; only keys, replies and the `closed` error factory need
/// to cross threads on native. `closed` runs outside NSH if the owner is gone.
///
/// Requests run concurrently. When SWR drops a fetch future, its owner task
/// drops the corresponding load future. A transport must itself support
/// cancellation on drop; a separately spawned task is not automatically stopped.
///
/// ```no_run
/// use nsh_core::prelude::*;
/// use swr_nsh::{client, owner_fetcher};
///
/// let cache = client();
/// let sites = owner_fetcher(
///     |(_, id): (&'static str, u64)| async move {
///         let response = fetch(format!("https://example.org/sites/{id}")).await?;
///         if response.ok() { Ok(response.text()) } else { Err(format!("HTTP {}", response.status())) }
///     },
///     || "session ended".to_owned(),
/// );
/// let query = cache.query(move |c| Some(c.subscribe(("sites", 42), sites.clone(), Default::default())));
/// ```
pub fn owner_fetcher<K, T, E, Fut>(
    load: impl Fn(K) -> Fut + 'static,
    closed: impl Fn() -> E + Clone + MaybeSend + MaybeSync + 'static,
) -> impl Fetcher<K, T, E> + Clone
where
    K: MaybeSend + 'static,
    T: MaybeSend + 'static,
    E: MaybeSend + 'static,
    Fut: Future<Output = Result<T, E>> + 'static,
{
    let (tx, mut rx) = mpsc::unbounded_channel::<(K, oneshot::Sender<Result<T, E>>)>();
    // Only the sender crosses the executor boundary. NSH restores this owner
    // on each poll, so even the synchronous part of `load` sees its runtime.
    spawn(async move {
        let load = Rc::new(load);
        while let Some((key, mut reply)) = rx.recv().await {
            let load = load.clone();
            spawn(async move {
                if reply.is_closed() {
                    return;
                }
                let mut request = pin!(load(key));
                let result = poll_fn(|cx| {
                    // Check cancellation first so a closed receiver never polls the load again.
                    if reply.poll_closed(cx).is_ready() {
                        return Poll::Ready(None);
                    }
                    request.as_mut().poll(cx).map(Some)
                })
                .await;
                if let Some(result) = result {
                    // The receiver may have been dropped after the cancellation check.
                    let _ = reply.send(result);
                }
            });
        }
    });
    move |key: K| {
        let closed = closed.clone();
        let (reply, result) = oneshot::channel();
        // A failed send drops `reply`, just like disposal during a load.
        let _ = tx.send((key, reply));
        async move { result.await.unwrap_or_else(|_| Err(closed())) }
    }
}
