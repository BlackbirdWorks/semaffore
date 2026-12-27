//! The one way a background task goes on after a panic (semaphore recovers in its background loops).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;

use crate::poll::Waiter;

/// The payload is never read: it may hold request or file content. The panic hook tells the location.
fn told(task: &'static str) {
    tracing::error!(task, "a background task panicked; it goes on");
}

/// Runs one round of the background task `task`. A panic is logged and gives `None`.
///
/// The caller keeps no half-made state across a `None`.
pub async fn guarded<T>(task: &'static str, round: impl Future<Output = T>) -> Option<T> {
    AssertUnwindSafe(round)
        .catch_unwind()
        .await
        .map_err(|_| told(task))
        .ok()
}

/// [`guarded`] for a round that does not wait.
pub fn guarded_call<T>(task: &'static str, round: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(round))
        .map_err(|_| told(task))
        .ok()
}

/// Waits one interval after a panic. A waiter that panics too is replaced by the timer, so that no task spins.
pub async fn pause(task: &'static str, waiter: &dyn Waiter, interval: Duration) {
    if guarded(task, async { waiter.wait(interval).await })
        .await
        .is_none()
    {
        tokio::time::sleep(interval).await;
    }
}
