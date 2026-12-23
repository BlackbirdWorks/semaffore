//! The end of the run joins its background tasks on one bound and aborts what is still running (semaphore
//! `joinLoops`), so nothing of a task that was cut runs while the telemetry stops.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore::app::{
    RunError, TELEMETRY_BOUND, cut_by_hard_stop, end_run, join_bounded, spawn_flusher, stop_tasks,
};
use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::{Notify, watch};

/// One answer of one flag, counted as a published flag set counts it.
fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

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
    fn kind(&self) -> &'static str {
        "valkey"
    }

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

#[tokio::test(start_paused = true)]
async fn a_flusher_stuck_in_a_store_call_is_aborted_at_the_bound_and_does_not_run_on() {
    struct Case {
        name: &'static str,
        want_calls: usize,
    }
    let cases = [Case {
        name: "one store call that never returns",
        want_calls: 1,
    }];
    for case in cases {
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
        let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
        let (stop, stopped) = watch::channel(false);
        count(&ledger, "s", "a", 100);
        let task = spawn_flusher(flusher, ticking, stopped);
        waiter.tick();
        inside.notified().await;
        assert!(
            !gone.load(Ordering::SeqCst),
            "{}: the call is still held open",
            case.name
        );
        let _ = stop.send(true);
        assert!(
            !join_bounded(task, BOUND).await,
            "{}: the bound cut the task",
            case.name
        );
        // the flusher and the call it held are dropped by now, not left to run: nothing of it moves again
        assert!(
            gone.load(Ordering::SeqCst),
            "{}: the store call was dropped with the task",
            case.name
        );
        waiter.tick();
        tokio::task::yield_now().await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            case.want_calls,
            "{}: no call after the abort",
            case.name
        );
    }
}

#[tokio::test(start_paused = true)]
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
#[tokio::test(start_paused = true)]
async fn a_second_signal_ends_the_exporter_window() {
    struct Case {
        name: &'static str,
        bound: Duration,
    }
    let cases = [Case {
        name: "a store call that never returns, a bound of a minute",
        bound: Duration::from_secs(60),
    }];
    for case in cases {
        let calls = Arc::new(AtomicUsize::new(0));
        let inside = Arc::new(Notify::new());
        let gone = Arc::new(AtomicBool::new(false));
        let ledger = Arc::new(UsageLedger::new());
        let flusher = Arc::new(Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::new(StuckSink {
                calls,
                inside: Arc::clone(&inside),
                gone: Arc::clone(&gone),
            }),
            FlushSettings {
                drain_timeout: case.bound,
                ..FlushSettings::default()
            },
        ));
        let waiter = Arc::new(ManualWaiter::new());
        let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
        let (stop, stopped) = watch::channel(false);
        let (hard, mut hard_rx) = watch::channel(false);
        count(&ledger, "s", "a", 100);
        let task = spawn_flusher(Arc::clone(&flusher), ticking, stopped);
        waiter.tick();
        inside.notified().await;
        let _ = stop.send(true);
        let window = cut_by_hard_stop(
            stop_tasks(Some((task, flusher)), Vec::new(), Vec::new(), case.bound),
            &mut hard_rx,
        );
        tokio::pin!(window);
        // the window is open: nothing ends it but the second signal
        let timed_out = tokio::time::timeout(BOUND, &mut window).await;
        assert!(
            matches!(timed_out, Err(tokio::time::error::Elapsed { .. })),
            "{}: the window ended by itself: {timed_out:?}",
            case.name
        );
        let _ = hard.send(true);
        let ended = tokio::time::timeout(Duration::from_secs(20), window)
            .await
            .expect("the second signal did not end the window");
        assert_eq!(ended, None, "{}: the stage was cut", case.name);
        // the aborted task is queued ahead of this one: it is dropped by the time this one runs again
        tokio::task::yield_now().await;
        assert!(
            gone.load(Ordering::SeqCst),
            "{}: the store call was dropped at the cut",
            case.name
        );
    }
}

/// A store that takes `delay` for each write and counts the records it was given.
struct SlowSink {
    delay: Duration,
    written: Arc<AtomicUsize>,
}

impl UsageSink for SlowSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            // the delay is the thing under test: a sink that is slower or faster than the drain time
            tokio::time::sleep(self.delay).await;
            let count = records
                .iter()
                .map(|record| usize::try_from(record.count).unwrap_or(0))
                .sum::<usize>();
            self.written.fetch_add(count, Ordering::SeqCst);
            Ok(())
        })
    }
}

/// A flusher on `sink` that has been told to stop, with its task.
fn stopping_flusher(
    sink: Arc<dyn UsageSink>,
    drain_timeout: Duration,
) -> (tokio::task::JoinHandle<()>, Arc<Flusher>) {
    let ledger = Arc::new(UsageLedger::new());
    for _ in 0..5 {
        count(&ledger, "s", "a", 100);
    }
    let flusher = Arc::new(Flusher::new(
        "usage",
        ledger,
        sink,
        FlushSettings {
            drain_timeout,
            ..FlushSettings::default()
        },
    ));
    let (stop, stopped) = watch::channel(false);
    let task = spawn_flusher(Arc::clone(&flusher), Arc::new(ManualWaiter::new()), stopped);
    let _ = stop.send(true);
    (task, flusher)
}

/// The final usage flush has the window of the exporter, not what the timeout left (Go `drainEvents`): the store is
/// slow, the timeout is shorter than the window, and every count is written; a flusher that never ends is cut at its
/// own window and takes nothing from the time the other tasks have.
#[tokio::test(start_paused = true)]
async fn the_exporter_window_is_its_own_and_the_rest_keeps_the_timeout() {
    struct Case {
        name: &'static str,
        delay: Option<Duration>,
        window: Duration,
        remaining: Duration,
        stuck_task: bool,
        want: (usize, bool, Duration),
    }
    let cases = [
        Case {
            name: "a slow store, window longer than the timeout",
            delay: Some(Duration::from_secs(5)),
            window: Duration::from_secs(10),
            remaining: Duration::from_secs(2),
            stuck_task: false,
            want: (5, true, Duration::from_secs(5)),
        },
        Case {
            name: "a stuck store is cut at the window, a stuck task at the timeout after it",
            delay: None,
            window: Duration::from_secs(4),
            remaining: Duration::from_secs(2),
            stuck_task: true,
            want: (0, false, Duration::from_secs(6)),
        },
    ];
    for case in cases {
        let written = Arc::new(AtomicUsize::new(0));
        let sink: Arc<dyn UsageSink> = match case.delay {
            Some(delay) => Arc::new(SlowSink {
                delay,
                written: Arc::clone(&written),
            }),
            None => Arc::new(StuckSink {
                calls: Arc::new(AtomicUsize::new(0)),
                inside: Arc::new(Notify::new()),
                gone: Arc::new(AtomicBool::new(false)),
            }),
        };
        let (task, flusher) = stopping_flusher(sink, case.window);
        let tasks = if case.stuck_task {
            vec![tokio::spawn(std::future::pending::<()>())]
        } else {
            Vec::new()
        };
        let started = tokio::time::Instant::now();
        let all = stop_tasks(Some((task, flusher)), tasks, Vec::new(), case.remaining).await;
        assert_eq!(
            (written.load(Ordering::SeqCst), all, started.elapsed()),
            case.want,
            "{}",
            case.name
        );
    }
}

fn hard_stop_pair() -> (watch::Sender<bool>, watch::Receiver<bool>) {
    watch::channel(false)
}

/// The last stage has a bound of its own, whatever the shutdown timeout is (Go `stopTelemetryBound`).
#[tokio::test(start_paused = true)]
async fn telemetry_stops_on_a_bound_of_its_own() {
    let (_hard, hard_rx) = hard_stop_pair();
    let seen = Arc::new(std::sync::OnceLock::new());
    let taken = Arc::clone(&seen);
    let result = end_run(
        Ok(()),
        async { true },
        move |bound| async move {
            let _ = taken.set(bound);
        },
        hard_rx,
        tokio::spawn(async {}),
    )
    .await;
    assert!(result.is_ok());
    assert_eq!(seen.get(), Some(&TELEMETRY_BOUND));
    assert_eq!(TELEMETRY_BOUND, Duration::from_secs(3));
}

/// The second signal and the two last stages (Go `TestShutdownSecondSignalEndsTheLastStage` holds the core stop, which
/// is `tasks` here; `stopTelemetry` returns nothing, so a cut telemetry stage is not an error).
#[tokio::test(start_paused = true)]
async fn a_second_signal_ends_the_core_stop_with_an_error_and_the_telemetry_stop_without_one() {
    struct Case {
        name: &'static str,
        hold_tasks: bool,
        want_hard_stop: bool,
    }
    let cases = [
        Case {
            name: "core stop held",
            hold_tasks: true,
            want_hard_stop: true,
        },
        Case {
            name: "telemetry stop held",
            hold_tasks: false,
            want_hard_stop: false,
        },
    ];
    for case in cases {
        let (hard, hard_rx) = hard_stop_pair();
        let hold_tasks = case.hold_tasks;
        let run = end_run(
            Ok(()),
            async move {
                if hold_tasks {
                    std::future::pending::<()>().await;
                }
                true
            },
            |_| async {
                std::future::pending::<()>().await;
            },
            hard_rx,
            tokio::spawn(async {}),
        );
        tokio::pin!(run);
        let timed_out = tokio::time::timeout(Duration::from_secs(20), &mut run).await;
        assert!(
            matches!(timed_out, Err(tokio::time::error::Elapsed { .. })),
            "{}: the held stage ended by itself: {timed_out:?}",
            case.name
        );
        let _ = hard.send(true);
        let result = run.await;
        assert_eq!(
            matches!(result, Err(RunError::HardStop)),
            case.want_hard_stop,
            "{}: {result:?}",
            case.name
        );
        assert!(
            result.is_ok() != case.want_hard_stop,
            "{}: only the hard stop is an error",
            case.name
        );
    }
}

/// A stage that a second signal drops before its first poll still aborts what it was to stop: none runs on detached.
#[tokio::test(start_paused = true)]
async fn a_stop_that_is_never_polled_aborts_its_tasks() {
    struct Case {
        name: &'static str,
        want_aborted: bool,
    }
    let cases = [Case {
        name: "one task that never ends",
        want_aborted: true,
    }];
    for case in cases {
        let (ends, ended) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ends = ends;
            std::future::pending::<()>().await;
        });
        drop(stop_tasks(None, vec![task], Vec::new(), BOUND));
        let gone = tokio::time::timeout(BOUND, ended).await;
        assert_eq!(
            matches!(gone, Ok(Err(_))),
            case.want_aborted,
            "{}: {gone:?}",
            case.name
        );
    }
}
