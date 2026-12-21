//! The end of the run joins its background tasks on one bound and aborts what is still running (semaphore
//! `joinLoops`), so nothing of a task that was cut runs while the telemetry stops.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore::app::{cut_by_hard_stop, join_bounded, spawn_flusher};
use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::{Notify, watch};

const BOUND: Duration = Duration::from_millis(200);

/// Sets the flag when it is dropped: the future that held it is gone.
struct Gone(Arc<AtomicBool>);

impl Drop for Gone {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A store call that never returns; it counts its calls and tells when one is inside.
struct StuckSink {
    calls: Arc<AtomicUsize>,
    inside: Arc<Notify>,
    gone: Arc<AtomicBool>,
}

impl UsageSink for StuckSink {
    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let guard = Gone(Arc::clone(&self.gone));
        self.inside.notify_one();
        Box::pin(async move {
            let _guard = guard;
            std::future::pending::<Result<(), UsageError>>().await
        })
    }
}

#[tokio::test]
async fn a_flusher_stuck_in_a_store_call_is_aborted_at_the_bound_and_does_not_run_on() {
    let calls = Arc::new(AtomicUsize::new(0));
    let inside = Arc::new(Notify::new());
    let gone = Arc::new(AtomicBool::new(false));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(StuckSink {
            calls: Arc::clone(&calls),
            inside: Arc::clone(&inside),
            gone: Arc::clone(&gone),
        }),
        FlushSettings::default(),
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = waiter.clone();
    let (stop, stopped) = watch::channel(false);
    ledger.count("s", "a", 100);
    let task = spawn_flusher(flusher, ticking, stopped);
    waiter.tick();
    inside.notified().await;
    assert!(!gone.load(Ordering::SeqCst), "the call is still held open");
    let _ = stop.send(true);
    assert!(!join_bounded(task, BOUND).await, "the bound cut the task");
    // the flusher and the call it held are dropped by now, not left to run: nothing of it moves again
    assert!(
        gone.load(Ordering::SeqCst),
        "the store call was dropped with the task"
    );
    waiter.tick();
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no call after the abort");
}

#[tokio::test]
async fn a_task_is_joined_at_the_bound_or_ended_by_itself() {
    struct Case {
        name: &'static str,
        stuck: bool,
        want: bool,
    }
    let cases = [
        Case {
            name: "a task that ends by itself",
            stuck: false,
            want: true,
        },
        Case {
            name: "a task that never ends",
            stuck: true,
            want: false,
        },
    ];
    for case in cases {
        let gone = Arc::new(AtomicBool::new(false));
        let guard = Gone(Arc::clone(&gone));
        let stuck = case.stuck;
        let task = tokio::spawn(async move {
            let _guard = guard;
            if stuck {
                std::future::pending::<()>().await;
            }
        });
        assert_eq!(join_bounded(task, BOUND).await, case.want, "{}", case.name);
        assert!(
            gone.load(Ordering::SeqCst),
            "{}: the task is gone when the join returns",
            case.name
        );
    }
}

/// The second signal ends the window in which the background tasks are stopped (Go
/// `TestShutdownSecondSignalEndsTheExporterWindow`): the flusher sits in a store call that never returns, the bound is
/// a minute, and the second signal ends the stage at once.
#[tokio::test]
async fn a_second_signal_ends_the_exporter_window() {
    let calls = Arc::new(AtomicUsize::new(0));
    let inside = Arc::new(Notify::new());
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(StuckSink {
            calls,
            inside: Arc::clone(&inside),
            gone: Arc::new(AtomicBool::new(false)),
        }),
        FlushSettings::default(),
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = waiter.clone();
    let (stop, stopped) = watch::channel(false);
    let (hard, mut hard_rx) = watch::channel(false);
    ledger.count("s", "a", 100);
    let task = spawn_flusher(flusher, ticking, stopped);
    waiter.tick();
    inside.notified().await;
    let _ = stop.send(true);
    let window = cut_by_hard_stop(join_bounded(task, Duration::from_secs(60)), &mut hard_rx);
    tokio::pin!(window);
    // the window is open: nothing ends it but the second signal
    assert!(
        tokio::time::timeout(BOUND, &mut window).await.is_err(),
        "the window ended by itself"
    );
    let _ = hard.send(true);
    let ended = tokio::time::timeout(Duration::from_secs(20), window)
        .await
        .expect("the second signal did not end the window");
    assert_eq!(ended, None, "the stage was cut");
}
