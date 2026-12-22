//! Execute state-machine effects after releasing the cache lock.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;

use super::Shared;
use crate::machine::{Effect, Event, HandleOutput, Outcome};

impl Shared {
    pub(crate) fn dispatch(self: &Arc<Self>, event: Event) -> Outcome {
        let now = self.runtime.now();
        let HandleOutput { outcome, effects } = self.inner.lock().handle(event, now);
        // Loading, spawning, notifying and dropping signals can all wake other
        // tasks. The temporary lock guard above must not outlive its statement.
        for effect in effects {
            self.execute(effect);
        }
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
                    // Defer even constructing the loader future until the first
                    // cancellation check. Detached flights have no signal.
                    let mut load = pin!(async move { fetcher().await });
                    let result = if let Some(mut cancel) = cancel {
                        poll_fn(|cx| {
                            if Pin::new(&mut cancel).poll(cx).is_ready() {
                                return Poll::Ready(None);
                            }
                            load.as_mut().poll(cx).map(Some)
                        })
                        .await
                    } else {
                        Some(load.await)
                    };
                    let Some(result) = result else { return };
                    if let Some(shared) = weak.upgrade() {
                        shared.dispatch(Event::Commit { flight, result });
                    }
                }));
            }
            Effect::ReleaseFetchSignal(signal) => drop(signal),
            Effect::Notify { tx, snapshot } => {
                // A concurrent commit may have already published a newer snapshot.
                tx.send_if_modified(|current| {
                    if snapshot.version <= current.version {
                        return false;
                    }
                    *current = snapshot;
                    true
                });
            }
            Effect::ScheduleTimer {
                key,
                kind,
                at,
                generation,
            } => {
                let weak = Arc::downgrade(self);
                let runtime = Arc::clone(&self.runtime);
                self.runtime.spawn(Box::pin(async move {
                    runtime.sleep_until(at).await;
                    if let Some(shared) = weak.upgrade() {
                        shared.dispatch(Event::TimerFired {
                            key,
                            kind,
                            generation,
                        });
                    }
                }));
            }
        }
    }
}
