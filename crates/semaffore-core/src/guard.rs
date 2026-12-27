//! The one way a background task goes on after a panic (semaphore recovers in its background loops).

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;

use crate::poll::Waiter;

/// The message of a panic, for a log line that may tell it (Go logs it). It never goes into an answer or a span, and
/// into a log line only where every secret it could quote is held by the [`crate::Scrubber`].
///
/// ```
/// let payload = std::panic::catch_unwind(|| panic!("boom")).unwrap_err();
/// assert_eq!(semaffore_core::panic_message(&*payload), "boom");
/// assert_eq!(semaffore_core::panic_message(&1_u8), "<non-string payload>");
/// ```
pub fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("<non-string payload>")
}

/// Does the log line of a caught panic carry its message? Only where every secret that it could quote is already
/// held by the [`crate::Scrubber`].
#[derive(Clone, Copy)]
enum PanicText {
    Logged,
    LocationOnly,
}

/// The line of a caught panic. Its place is in the line of the panic hook.
fn told(task: &'static str, payload: &(dyn Any + Send), text: PanicText) {
    match text {
        PanicText::Logged => {
            let panic = panic_message(payload);
            tracing::error!(task, panic, "a background task panicked; it goes on");
        }
        PanicText::LocationOnly => {
            tracing::error!(task, "a background task panicked; it goes on");
        }
    }
}

async fn guarded_with<T>(
    task: &'static str,
    round: impl Future<Output = T>,
    text: PanicText,
) -> Option<T> {
    AssertUnwindSafe(round)
        .catch_unwind()
        .await
        .map_err(|payload| told(task, &*payload, text))
        .ok()
}

fn call_with<T>(task: &'static str, round: impl FnOnce() -> T, text: PanicText) -> Option<T> {
    catch_unwind(AssertUnwindSafe(round))
        .map_err(|payload| told(task, &*payload, text))
        .ok()
}

/// Runs one round of the background task `task`. A panic is logged, without its message, and gives `None`.
///
/// The caller keeps no half-made state across a `None`.
pub async fn guarded<T>(task: &'static str, round: impl Future<Output = T>) -> Option<T> {
    guarded_with(task, round, PanicText::LocationOnly).await
}

/// [`guarded`] that logs the message of the panic too.
///
/// Only for a round whose input is safe: it works on what is published or on a request, and reads no configuration
/// text, so a secret it could quote is held by the [`crate::Scrubber`].
pub async fn guarded_logging_text<T>(
    task: &'static str,
    round: impl Future<Output = T>,
) -> Option<T> {
    guarded_with(task, round, PanicText::Logged).await
}

/// [`guarded`] for a round that does not wait.
pub fn guarded_call<T>(task: &'static str, round: impl FnOnce() -> T) -> Option<T> {
    call_with(task, round, PanicText::LocationOnly)
}

/// [`guarded_logging_text`] for a round that does not wait.
pub fn guarded_call_logging_text<T>(task: &'static str, round: impl FnOnce() -> T) -> Option<T> {
    call_with(task, round, PanicText::Logged)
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
