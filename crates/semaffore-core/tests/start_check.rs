//! The start check of a connection (semaphore `connectcheck`): `startup: wait` fails the start when the store refuses at
//! once and at `startTimeout` when it is down; `startup: skip` only reports.

#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::poll::{Awaited, Check, Waiter, run_check};
use semaffore_core::source::BoxFuture;
use semaffore_testhelpers::capture_logs;
use tokio::sync::watch;

/// A store whose first answers are given; the last one repeats.
struct Scripted {
    answers: Vec<Check>,
    at: AtomicUsize,
}

impl Awaited for Scripted {
    fn check(&self) -> BoxFuture<'_, Check> {
        let at = self.at.fetch_add(1, Ordering::Relaxed);
        let answer = self
            .answers
            .get(at)
            .or_else(|| self.answers.last())
            .copied()
            .unwrap_or(Check::Down);
        Box::pin(async move { answer })
    }

    fn wait_up(&self, _: Duration) -> BoxFuture<'_, Check> {
        self.check()
    }
}

/// A waiter that returns at once.
struct Now;

impl Waiter for Now {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::task::yield_now())
    }
}

const WHAT: &str = "the transaction commands MULTI and EXEC are not available";

#[tokio::test]
async fn a_skip_check_reports_a_refusal_once_and_ends() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Arc::new(Scripted {
        answers: vec![Check::Down, Check::Down, Check::Refused(WHAT)],
        at: AtomicUsize::new(0),
    });
    run_check("v", store.as_ref(), Duration::from_secs(1), &Now, stopped).await;
    assert_eq!(store.at.load(Ordering::Relaxed), 3);
    assert_eq!(
        log.lines_with("the store did not answer"),
        1,
        "once, not at each try"
    );
    assert_eq!(log.lines_with("segment store check failed"), 1);
}

#[tokio::test]
async fn a_skip_check_ends_when_the_store_passes() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted {
        answers: vec![Check::Down, Check::Passed],
        at: AtomicUsize::new(0),
    };
    run_check("v", &store, Duration::from_secs(1), &Now, stopped).await;
    assert_eq!(log.lines_with("segment store check passed"), 1);
}

#[tokio::test]
async fn a_stop_ends_a_check_of_a_store_that_stays_down() {
    let (stop, stopped) = watch::channel(false);
    let store = Scripted {
        answers: vec![Check::Down],
        at: AtomicUsize::new(0),
    };
    stop.send(true).unwrap();
    run_check("v", &store, Duration::from_secs(1), &Now, stopped).await;
    assert_eq!(store.at.load(Ordering::Relaxed), 1);
}
