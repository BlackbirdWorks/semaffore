//! A panic inside the usage flusher is told at error level and the flusher goes on: it writes at a later tick, and
//! `/info` shows it. Ticks are injected, nothing sleeps.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use rstest::rstest;
use semaffore::app::spawn_flusher;
use semaffore_core::{
    BoxFuture, FlushSettings, Flusher, Registry, Status, Stores, UsageError, UsageLedger,
    UsageRecord, UsageSink, Waiter,
};
use semaffore_http::config_info;
use semaffore_testhelpers::{ManualWaiter, capture_logs, test_timeout};
use tokio::sync::watch;

/// Panics in its first write, takes the next ones and keeps the flags of what it took.
#[derive(Default)]
struct PanickingSink {
    calls: AtomicU64,
    written: Mutex<Vec<String>>,
}

impl UsageSink for PanickingSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let before = self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            assert!(before != 0, "the sink double panics on a flush");
            let flags = records.iter().map(|record| record.flag.clone());
            self.written.lock().unwrap().extend(flags);
            Ok(())
        })
    }
}

/// What `/info` says of the exporters.
fn info(status: &Status) -> serde_json::Value {
    let snapshot = Registry::default().load();
    let info = serde_json::to_value(config_info(status, &snapshot, Timestamp::UNIX_EPOCH)).unwrap();
    let mut exporters = info["exporters"].clone();
    let at = exporters[0].as_object_mut().unwrap().remove("lastErrorAt");
    assert_eq!(at.is_some(), exporters[0]["lastError"] != "none", "{info}");
    exporters
}

/// `written` is left out of `/info` while nothing was written.
fn exporter(last_error: &str, written: Option<i64>) -> serde_json::Value {
    let mut want = serde_json::json!([{
        "name": "usage",
        "kind": "valkey",
        "state": "running",
        "lastError": last_error,
        "flushFailures": 1,
        "queued": 0,
        "usageLost": 1,
        "usageDropped": 1,
        "readOnly": false,
    }]);
    if let Some(written) = written {
        want[0]["usageWritten"] = written.into();
    }
    want
}

/// Yields until `done` holds, under a guard against a hang.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let reached = tokio::time::timeout(test_timeout(), async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(reached.is_ok(), "{what}");
}

mod spawn_flusher {
    use super::{
        Arc, FlushSettings, Flusher, ManualWaiter, PanickingSink, Status, Stores, Timestamp,
        UsageLedger, Waiter, capture_logs, exporter, info, rstest, spawn_flusher, until, watch,
    };

    /// The rows run on the one thread of the test runtime, so the captured log sees the spawned tasks.
    #[rstest]
    #[tokio::test]
    async fn a_flusher_writes_again_after_a_panic() {
        let log = capture_logs();
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(PanickingSink::default());
        let flusher = Arc::new(
            Flusher::new(
                "usage",
                Arc::clone(&ledger),
                Arc::<PanickingSink>::clone(&sink),
                FlushSettings::default(),
            )
            .with_clock(Arc::new(semaffore_testhelpers::FixedClock(
                Timestamp::UNIX_EPOCH,
            ))),
        );
        let status = Status::new();
        status.set_adapters(Stores::default(), vec![Arc::clone(&flusher)]);
        let waiter = Arc::new(ManualWaiter::new());
        let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
        let (stop, stopped) = watch::channel(false);
        let flags = ledger.retain("s", ["a", "b"].into_iter());
        flags.count("a", 100);
        let watched = spawn_flusher(Arc::clone(&flusher), ticking, stopped);
        waiter.tick();
        until("the flusher pauses or ends", || {
            waiter.waits() >= 2 || watched.is_finished()
        })
        .await;
        assert!(!watched.is_finished(), "the task goes on");
        assert_eq!(info(&status), exporter("panic", None), "after the panic");
        flags.count("b", 101);
        waiter.tick();
        until("the flusher waits its interval", || waiter.waits() >= 3).await;
        waiter.tick();
        until("the next flush writes", || flusher.stats().written() == 1).await;
        assert_eq!(
            info(&status),
            exporter("none", Some(1)),
            "after the later flush"
        );
        assert_eq!(
            (
                *sink.written.lock().unwrap() == ["b"],
                flusher.state().usage_dropped
            ),
            (true, 1),
            "the counts in hand at the panic are dropped, not sent again"
        );
        assert_eq!(log.lines_with("background task panicked"), 1, "told once");
        stop.send_replace(true);
        assert!(watched.await.is_ok());
        assert_eq!(flusher.state().state, "stopped");
    }
}

/// Panics in its first write, after a use was counted meanwhile; takes the next ones.
struct CountsThenPanics {
    calls: AtomicU64,
    ledger: Arc<UsageLedger>,
    written: Mutex<Vec<String>>,
}

impl UsageSink for CountsThenPanics {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let before = self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if before == 0 {
                self.ledger
                    .retain("s", std::iter::once("b"))
                    .count("b", 101);
                panic!("the sink double panics on a flush");
            }
            let flags = records.iter().map(|record| record.flag.clone());
            self.written.lock().unwrap().extend(flags);
            Ok(())
        })
    }
}

/// The stop comes while the flusher pauses after the panic of a ticked flush; else the drain itself panics.
#[rstest]
#[case::a_stop_during_the_pause(true)]
#[case::a_panic_in_the_drain(false)]
#[tokio::test]
async fn a_stop_around_a_panic_still_drains_what_is_owed(#[case] in_the_pause: bool) {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(CountsThenPanics {
        calls: AtomicU64::new(0),
        ledger: Arc::clone(&ledger),
        written: Mutex::default(),
    });
    let flusher = Arc::new(
        Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::<CountsThenPanics>::clone(&sink),
            FlushSettings::default(),
        )
        .with_clock(Arc::new(semaffore_testhelpers::FixedClock(
            Timestamp::UNIX_EPOCH,
        ))),
    );
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let (stop, stopped) = watch::channel(false);
    let flags = ledger.retain("s", std::iter::once("a"));
    flags.count("a", 100);
    let watched = spawn_flusher(Arc::clone(&flusher), ticking, stopped);
    until("the flusher waits", || waiter.waits() >= 1).await;
    if in_the_pause {
        waiter.tick();
        until("the flusher pauses", || waiter.waits() >= 2).await;
    }
    stop.send_replace(true);
    until("the flusher ends", || watched.is_finished()).await;
    assert_eq!(
        (sink.written.lock().unwrap().clone(), flusher.owed_count()),
        (vec!["b".to_owned()], 0)
    );
}
