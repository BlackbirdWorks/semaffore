//! The one way a background task goes on after a panic (semaphore recovers in its background loops).

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;

use crate::poll::Waiter;

/// How many payloads [`discard_panic`] drops before it leaks the one in hand.
const DROP_ROUNDS: u8 = 8;

/// Drops the payload of a caught panic, so that a payload whose `Drop` panics does not end the task that caught it.
///
/// The payload is never read: it may hold request or file content. The panic hook tells the location. What a panicking
/// drop throws is dropped the same way, eight payloads in all; a chain that still panics then is leaked.
///
/// ```
/// let payload = std::panic::catch_unwind(|| std::panic::panic_any(7_u8)).unwrap_err();
/// semaffore_core::discard_panic(payload);
/// ```
pub fn discard_panic(mut payload: Box<dyn Any + Send>) {
    for _ in 0..DROP_ROUNDS {
        match catch_unwind(AssertUnwindSafe(move || drop(payload))) {
            Ok(()) => return,
            Err(next) => payload = next,
        }
    }
    // a chain this long may never end: what is left is leaked, not run
    let _kept = std::mem::ManuallyDrop::new(payload);
}

fn told(task: &'static str, payload: Box<dyn Any + Send>) {
    discard_panic(payload);
    tracing::error!(task, "a background task panicked; it goes on");
}

/// Runs one round of the background task `task`. A panic is logged and gives `None`.
///
/// The caller keeps no half-made state across a `None`.
pub async fn guarded<T>(task: &'static str, round: impl Future<Output = T>) -> Option<T> {
    AssertUnwindSafe(round)
        .catch_unwind()
        .await
        .map_err(|payload| told(task, payload))
        .ok()
}

/// [`guarded`] for a round that does not wait.
pub fn guarded_call<T>(task: &'static str, round: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(round))
        .map_err(|payload| told(task, payload))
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
