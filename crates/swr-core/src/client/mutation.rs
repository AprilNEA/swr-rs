//! Shared cancellation and completion protocol for both mutation APIs.

use std::future::Future;
use std::sync::Arc;

use super::SwrClient;
use crate::machine::{Event, MutationResult, MutationToken, Outcome};
use crate::{CacheWrite, ErasedValue, IntoQueryKey, MaybeSend, MaybeSync, MutateOptions, QueryKey};

impl SwrClient {
    /// Start an optimistic mutation when first polled. Only the latest write
    /// for this key can commit, but each caller receives its own result.
    /// A later [`set`](Self::set) also supersedes pending mutations.
    ///
    /// Fetch commits are blocked until all outstanding mutations settle.
    /// Dropping the future aborts the mutation, respecting `rollback_on_error`
    /// and `revalidate`. `Ok(None)` and `populate: false` leave an optimistic
    /// value visible but not fresh. For independent write and read types use
    /// [`Binding::mutate`](crate::Binding::mutate).
    ///
    /// # Errors
    ///
    /// Returns the mutation future's error in an [`Arc`], even if another
    /// write has superseded this mutation.
    pub async fn mutate<K, T, E, Fut>(
        &self,
        key: K,
        opts: MutateOptions<T>,
        fut: Fut,
    ) -> Result<Option<Arc<T>>, Arc<E>>
    where
        K: IntoQueryKey<T, E>,
        T: MaybeSend + MaybeSync + 'static,
        E: MaybeSend + MaybeSync + 'static,
        Fut: Future<Output = Result<Option<T>, E>>,
    {
        let MutateOptions {
            populate,
            rollback_on_error,
            ..
        } = opts;
        let guard = MutationGuard::begin(self, QueryKey::dynamic(key), opts);
        let result = fut.await.map(|v| v.map(Arc::new)).map_err(Arc::new);
        guard.finish(match &result {
            Ok(Some(value)) if populate => {
                MutationResult::Write(CacheWrite::Replace(value.clone()))
            }
            Ok(_) => MutationResult::KeepDisplayed,
            Err(error) => MutationResult::Failed {
                error: Some(error.clone()),
                rollback: rollback_on_error,
            },
        });
        result
    }
}

/// The guard borrows the same client as the calling future. Moving the ticket
/// out on normal completion prevents Drop from dispatching a second end event.
pub(super) struct MutationGuard<'a> {
    client: &'a SwrClient,
    token: Option<MutationToken>,
    rollback: bool,
    revalidate: bool,
}

impl<'a> MutationGuard<'a> {
    pub(super) fn begin<T: MaybeSend + MaybeSync + 'static>(
        client: &'a SwrClient,
        key: QueryKey,
        opts: MutateOptions<T>,
    ) -> Self {
        let optimistic = opts.optimistic.map(|data| Arc::new(data) as ErasedValue);
        let outcome = client
            .shared
            .dispatch(Event::MutateBegin { key, optimistic });
        let Outcome::Mutation(token) = outcome else {
            unreachable!("MutateBegin events yield Mutation outcomes");
        };
        Self {
            client,
            token: Some(token),
            rollback: opts.rollback_on_error,
            revalidate: opts.revalidate,
        }
    }

    pub(super) fn finish(mut self, result: MutationResult) {
        self.end(result);
    }

    fn end(&mut self, result: MutationResult) {
        if let Some(token) = self.token.take() {
            self.client.shared.dispatch(Event::MutateEnd {
                token,
                result,
                revalidate: self.revalidate,
            });
        }
    }
}

impl Drop for MutationGuard<'_> {
    fn drop(&mut self) {
        self.end(MutationResult::Failed {
            error: None,
            rollback: self.rollback,
        });
    }
}
