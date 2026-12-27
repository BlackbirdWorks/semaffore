//! The one way a background task goes on after a panic (semaphore recovers in its background loops).

use std::any::Any;
use std::borrow::Cow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;

use crate::poll::Waiter;
use crate::scrub::scrubbed;

/// The message of a panic, for the log line that tells it (Go logs it too). It never goes into an answer or a span.
///
/// Every panic line takes its message from here: configured secret values are replaced with `[redacted]`
/// (see [`redact_in_panics`](crate::redact_in_panics)).
///
/// ```
/// let payload = std::panic::catch_unwind(|| panic!("boom")).unwrap_err();
/// assert_eq!(semaffore_core::panic_message(&*payload), "boom");
/// assert_eq!(semaffore_core::panic_message(&1_u8), "<non-string payload>");
/// ```
pub fn panic_message(payload: &(dyn Any + Send)) -> Cow<'_, str> {
    let text = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("<non-string payload>");
    scrubbed(text)
}

fn told(task: &'static str, payload: &(dyn Any + Send)) {
    let panic: &str = &panic_message(payload);
    tracing::error!(task, panic, "a background task panicked; it goes on");
}

/// Runs one round of the background task `task`. A panic is logged and gives `None`.
///
/// The caller keeps no half-made state across a `None`.
pub async fn guarded<T>(task: &'static str, round: impl Future<Output = T>) -> Option<T> {
    AssertUnwindSafe(round)
        .catch_unwind()
        .await
        .map_err(|payload| told(task, &*payload))
        .ok()
}

/// [`guarded`] for a round that does not wait.
pub fn guarded_call<T>(task: &'static str, round: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(round))
        .map_err(|payload| told(task, &*payload))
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
