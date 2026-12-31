//! A panic in the signal task: the shutdown goes on and a second signal is still heard. The signals and the wait are
//! injected, nothing sleeps.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore::signals::{Drain, StopSignals, spawn_signals};
use semaffore_core::{BoxFuture, Status, Waiter};
use semaffore_testhelpers::{capture_logs, test_timeout};
use tokio::sync::{mpsc, watch};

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

async fn told(what: &str, flag: &mut watch::Receiver<bool>) {
    let told = tokio::time::timeout(test_timeout(), flag.wait_for(|on| *on))
        .await
        .is_ok_and(|seen| seen.is_ok());
    assert!(told, "{what}");
}

mod spawn_signals {
    use super::{
        Arc, Drain, Duration, PanickingWaiter, Sent, Status, capture_logs, mpsc, rstest,
        spawn_signals, told,
    };

    #[rstest]
    #[tokio::test]
    async fn a_panic_in_the_drain_leaves_the_task_listening() {
        let log = capture_logs();
        let (send, signals) = mpsc::channel(1);
        let mut heard = spawn_signals(
            Ok(Sent(signals)),
            Drain {
                status: Arc::new(Status::new()),
                limiter: None,
                delay: Duration::from_secs(1),
                waiter: Arc::new(PanickingWaiter),
            },
        );
        assert!(send.send(()).await.is_ok());
        told("the first signal", &mut heard.signalled).await;
        told("the drain ends", &mut heard.drained).await;
        assert!(!*heard.hard.borrow());
        assert!(send.send(()).await.is_ok());
        told("the second signal", &mut heard.hard).await;
        assert_eq!(log.lines_with("background task panicked"), 1, "told once");
        heard.task.abort();
    }
}
