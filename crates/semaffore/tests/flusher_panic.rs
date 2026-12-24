//! A panic inside the usage flusher is told at error level and the flusher goes on: it writes at a later tick. Ticks are injected, nothing sleeps.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use semaffore::app::spawn_flusher;
use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use semaffore_testhelpers::{ManualWaiter, capture_logs, scaled};
use tokio::sync::watch;

/// One answer of one flag, counted as a published flag set counts it.
fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

/// Panics in its first write, takes the next ones.
#[derive(Default)]
struct PanickingSink {
    calls: AtomicU64,
}

impl UsageSink for PanickingSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let before = self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            assert!(before != 0, "the sink double panics on a flush");
            Ok(())
        })
    }
}

/// Yields until `done` holds, under a guard against a hang.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let reached = tokio::time::timeout(scaled(Duration::from_secs(20)), async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(reached.is_ok(), "{what}");
}

/// The rows run on the one thread of the test runtime, so the captured log sees the spawned tasks.
#[tokio::test]
async fn a_flusher_writes_again_after_a_panic() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(PanickingSink::default());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<PanickingSink>::clone(&sink),
        FlushSettings::default(),
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let (stop, stopped) = watch::channel(false);
    count(&ledger, "s", "a", 100);
    let watched = spawn_flusher(Arc::clone(&flusher), ticking, stopped);
    waiter.tick();
    until("the flusher pauses or ends", || {
        waiter.waits() >= 2 || watched.is_finished()
    })
    .await;
    assert!(!watched.is_finished(), "the task goes on");
    let state = flusher.state();
    assert_eq!(
        (state.state, state.last_error, state.usage_lost),
        ("running", "panic", 1)
    );
    count(&ledger, "s", "a", 101);
    waiter.tick();
    until("the flusher waits its interval", || waiter.waits() >= 3).await;
    waiter.tick();
    until("the next flush writes", || flusher.stats().written() == 1).await;
    assert_eq!(flusher.state().last_error, "none");
    assert_eq!(log.lines_with("background task panicked"), 1, "told once");
    stop.send_replace(true);
    assert!(watched.await.is_ok());
    assert_eq!(flusher.state().state, "stopped");
}
