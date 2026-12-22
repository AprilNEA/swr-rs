//! Execute state-machine effects after releasing the cache lock.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::{Arc, Weak};
use std::task::Poll;

use tokio::sync::oneshot;

use super::Shared;
use crate::erased::ErasedValue;
use crate::machine::{
    Command, Commit, Effect, Event, Flight, HandleOutput, Interrupted, TimerToken,
};

/// Arm before calling `spawn`: an executor can discard an unpolled future.
/// A superseded flight cannot retire its replacement, even after eviction.
struct FlightGuard {
    shared: Weak<Shared>,
    flight: Option<Flight>,
}

impl FlightGuard {
    fn finish(mut self, result: Option<Result<ErasedValue, ErasedValue>>) {
        if let (Some(result), Some(flight), Some(shared)) =
            (result, self.flight.as_ref(), self.shared.upgrade())
        {
            shared.commit(flight, result);
        }
        // A signalled cancellation was already settled by the state machine.
        self.flight = None;
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(flight) = self.flight.take() {
            if let Some(shared) = self.shared.upgrade() {
                shared.dispatch(Interrupted(flight));
            }
        }
    }
}

// A lost shared GC task would otherwise prevent all later idle deadlines
// from scheduling a wake. Normal cancellation and completion disarm this guard.
struct TimerGuard {
    shared: Weak<Shared>,
    token: Option<TimerToken>,
}

impl TimerGuard {
    fn finish(mut self, fired: bool) {
        if let (true, Some(token)) = (fired, self.token.take()) {
            if let Some(shared) = self.shared.upgrade() {
                shared.dispatch(Event::TimerFired(token));
            }
        }
    }
}

impl Drop for TimerGuard {
    fn drop(&mut self) {
        if let Some(token) = &self.token {
            if let Some(shared) = self.shared.upgrade() {
                let signal = shared.inner.lock().abandon_timer(token);
                drop(signal);
            }
        }
    }
}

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
        let output = self.inner.lock().handle(command, now);
        self.publish(output)
    }

    fn commit(self: &Arc<Self>, flight: &Flight, result: Result<ErasedValue, ErasedValue>) {
        let now = self.runtime.now();
        let mut inner = self.inner.lock();
        if let Ok(value) = &result {
            if let Some(comparison) = inner.comparison(flight) {
                drop(inner);
                let equal = comparison.equal(value).then_some(&comparison);
                return self.dispatch(Commit {
                    flight,
                    result,
                    equal,
                });
            }
        }
        // No comparator or no committed data: finish with a single lock.
        let output = inner.handle(
            Commit {
                flight,
                result,
                equal: None,
            },
            now,
        );
        drop(inner);
        self.publish(output);
    }

    pub(super) fn publish<T>(self: &Arc<Self>, output: HandleOutput<T>) -> T {
        let HandleOutput {
            outcome,
            effects,
            retired,
        } = output;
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
                let guard = FlightGuard {
                    shared: Arc::downgrade(self),
                    flight: Some(flight),
                };
                self.runtime.spawn(Box::pin(async move {
                    let load = async move { fetcher().await };
                    let result = cancellable(load, cancel).await;
                    guard.finish(result);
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
                let guard = TimerGuard {
                    shared: Arc::downgrade(self),
                    token: Some(token),
                };
                let runtime = Arc::clone(&self.runtime);
                self.runtime.spawn(Box::pin(async move {
                    let sleep = async { runtime.sleep_until(at).await };
                    guard.finish(cancellable(sleep, Some(cancel)).await.is_some());
                }));
            }
        }
    }
}
