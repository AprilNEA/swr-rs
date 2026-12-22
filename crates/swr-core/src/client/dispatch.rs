//! Execute state-machine effects after releasing the cache lock.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;

use tokio::sync::oneshot;

use super::Shared;
use crate::machine::{Command, Effect, Event, HandleOutput};

/// Check cancellation before polling the work, including its first poll.
/// A revoked timer never needs to register a new OS or browser timeout.
async fn cancellable<F: Future>(
    work: F,
    cancel: Option<oneshot::Receiver<()>>,
) -> Option<F::Output> {
    let Some(mut cancel) = cancel else {
        return Some(work.await);
    };
    let mut work = pin!(work);
    poll_fn(|cx| {
        if Pin::new(&mut cancel).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(cx).map(Some)
    })
    .await
}

impl Shared {
    pub(crate) fn dispatch<C: Command>(self: &Arc<Self>, command: C) -> C::Output {
        let now = self.runtime.now();
        let HandleOutput {
            outcome,
            effects,
            retired,
        } = self.inner.lock().handle(command, now);
        // Publish the transition before destructors can re-enter this client.
        for effect in effects {
            self.execute(effect);
        }
        drop(retired);
        outcome
    }

    fn execute(self: &Arc<Self>, effect: Effect) {
        match effect {
            Effect::StartFetch {
                flight,
                fetcher,
                cancel,
            } => {
                let weak = Arc::downgrade(self);
                self.runtime.spawn(Box::pin(async move {
                    let load = async move { fetcher().await };
                    let Some(result) = cancellable(load, cancel).await else {
                        return;
                    };
                    if let Some(shared) = weak.upgrade() {
                        shared.dispatch(Event::Commit { flight, result });
                    }
                }));
            }
            Effect::ReleaseSignal(signal) => drop(signal),
            Effect::Notify { tx, mut snapshot } => {
                // A concurrent commit may have already published a newer snapshot.
                // Swap so neither snapshot is destroyed under the watch write lock.
                tx.send_if_modified(|current| {
                    if snapshot.version <= current.version {
                        return false;
                    }
                    std::mem::swap(current, &mut snapshot);
                    true
                });
            }
            Effect::ScheduleTimer { token, at, cancel } => {
                let weak = Arc::downgrade(self);
                let runtime = Arc::clone(&self.runtime);
                self.runtime.spawn(Box::pin(async move {
                    let sleep = async { runtime.sleep_until(at).await };
                    if cancellable(sleep, Some(cancel)).await.is_none() {
                        return;
                    }
                    if let Some(shared) = weak.upgrade() {
                        shared.dispatch(Event::TimerFired(token));
                    }
                }));
            }
        }
    }
}
