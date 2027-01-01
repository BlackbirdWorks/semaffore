//! A panic in the signal task: the shutdown goes on and a second signal is still heard; a source of signals that
//! panics stops the relay with an error. The signals and the wait are
//! injected, nothing sleeps.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore::app::{RunError, end_run, stopped_for};
use semaffore::signals::{Drain, StopSignals, spawn_signals};
use semaffore_core::{BoxFuture, Readiness, Status, TimerWaiter, Waiter};
use semaffore_testhelpers::{capture_logs, test_timeout, within_test_timeout};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Signals sent by the row.
struct Sent(mpsc::Receiver<()>);

impl StopSignals for Sent {
    fn next(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.0.recv().await;
        })
    }
}

/// Panics in the drain delay.
struct PanickingWaiter;

impl Waiter for PanickingWaiter {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async { panic!("the waiter double panics") })
    }
}

/// Panics when it is asked for a signal.
struct PanickingSource;

impl StopSignals for PanickingSource {
    fn next(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async { panic!("the signal source double panics") })
    }
}

/// One signal, then a panic; true once the signal was given.
struct OnceThenPanics(bool);

impl StopSignals for OnceThenPanics {
    fn next(&mut self) -> BoxFuture<'_, ()> {
        let given = std::mem::replace(&mut self.0, true);
        Box::pin(async move { assert!(!given, "the signal source double panics") })
    }
}

async fn told(what: &str, flag: &CancellationToken) {
    let told = tokio::time::timeout(test_timeout(), flag.cancelled())
        .await
        .is_ok();
    assert!(told, "{what}");
}

mod spawn_signals {
    use super::{
        Arc, Drain, Duration, OnceThenPanics, PanickingSource, PanickingWaiter, Readiness,
        RunError, Sent, Status, TimerWaiter, capture_logs, end_run, mpsc, rstest, spawn_signals,
        stopped_for, told, within_test_timeout,
    };

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_source_that_panics_drains_with_readiness_off_and_fails_the_run() {
        let status = Arc::new(Status::new());
        let heard = spawn_signals(
            Ok(PanickingSource),
            Drain {
                status: Arc::clone(&status),
                limiter: None,
                delay: Duration::from_secs(5),
                waiter: Arc::new(TimerWaiter),
            },
        );
        told("the stop", &heard.signalled).await;
        assert_eq!(status.readiness(), Readiness::NotReady("shutting-down"));
        assert!(!heard.drained.is_cancelled(), "the drain delay is kept");
        told("the drain ends", &heard.drained).await;
        assert!(!heard.hard.is_cancelled());
        let got = stopped_for(Ok(()), &heard.lost);
        assert!(matches!(got, Err(RunError::SignalsLost)), "{got:?}");
        assert_eq!(
            got.map_err(|error| error.to_string()),
            Err("shutdown: the source of stop signals was lost".to_owned())
        );
        heard.task.abort();
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_source_that_panics_after_the_first_signal_ends_the_run_with_success() {
        let log = capture_logs();
        let heard = spawn_signals(
            Ok(OnceThenPanics(false)),
            Drain {
                status: Arc::new(Status::new()),
                limiter: None,
                delay: Duration::from_secs(5),
                waiter: Arc::new(TimerWaiter),
            },
        );
        told("the first signal", &heard.signalled).await;
        told("the drain ends", &heard.drained).await;
        assert!(!heard.hard.is_cancelled());
        let ended = end_run(
            stopped_for(Ok(()), &heard.lost),
            async { true },
            |_| async {},
            heard.hard.clone(),
            heard.task,
        );
        let got = within_test_timeout("the run ends", ended).await;
        assert!(matches!(got, Ok(Ok(()))), "{got:?}");
        assert_eq!(log.lines_with("a second signal can no longer be heard"), 1);
        assert_eq!(log.lines_with("the stop signals can no longer be heard"), 0);
    }

    /// A task that is gone can hear no signal, so what waits for one goes on; no second signal came.
    #[rstest]
    #[tokio::test]
    async fn an_aborted_task_says_signalled_and_drained_but_not_hard() {
        let (_send, signals) = mpsc::channel(1);
        let heard = spawn_signals(
            Ok(Sent(signals)),
            Drain {
                status: Arc::new(Status::new()),
                limiter: None,
                delay: Duration::ZERO,
                waiter: Arc::new(PanickingWaiter),
            },
        );
        heard.task.abort();
        told("the signal", &heard.signalled).await;
        told("the drain ends", &heard.drained).await;
        assert!(!heard.hard.is_cancelled());
        assert!(!heard.lost.is_cancelled());
    }

    #[rstest]
    #[tokio::test]
    async fn a_panic_in_the_drain_leaves_the_task_listening() {
        let log = capture_logs();
        let (send, signals) = mpsc::channel(1);
        let heard = spawn_signals(
            Ok(Sent(signals)),
            Drain {
                status: Arc::new(Status::new()),
                limiter: None,
                delay: Duration::from_secs(1),
                waiter: Arc::new(PanickingWaiter),
            },
        );
        assert!(send.send(()).await.is_ok());
        told("the first signal", &heard.signalled).await;
        told("the drain ends", &heard.drained).await;
        assert!(!heard.hard.is_cancelled());
        assert!(send.send(()).await.is_ok());
        told("the second signal", &heard.hard).await;
        assert_eq!(log.lines_with("background task panicked"), 1, "told once");
        heard.task.abort();
    }
}
