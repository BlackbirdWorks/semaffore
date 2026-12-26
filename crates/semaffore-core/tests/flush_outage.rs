//! A usage store that stops answering: the flush ends, the operator is told once, and no count is lost or doubled. The
//! clock is paused: the times below are virtual.

#![cfg(test)]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use semaffore_core::{
    AttemptId, BoxFuture, FlushSettings, Flusher, RetrySettings, Settlement, TimerWaiter,
    UsageError, UsageLedger, UsageRecord, UsageSink,
};
use semaffore_testhelpers::capture_logs;
use tokio::time::Instant;

/// The io timeout of the client of the store (`EXPORTER_TIMEOUT`).
const IO_TIMEOUT: Duration = Duration::from_secs(30);

fn later(by: Duration) -> Instant {
    Instant::now().checked_add(by).unwrap()
}

/// A store that can fall silent. A call to a silent store ends after the io timeout of its client, or at the deadline
/// of the flush when that comes first; the answer of a write is then lost. It applies nothing while silent.
#[derive(Default)]
struct Store {
    silent: AtomicBool,
    attempts: AtomicU64,
    applied: Mutex<Vec<UsageRecord>>,
}

impl Store {
    async fn unanswered(until: Instant) {
        let _ = tokio::time::timeout_at(until, std::future::pending::<()>()).await;
    }

    async fn write(&self, records: &[UsageRecord], deadline: Instant) -> Result<(), UsageError> {
        if self.silent.load(Ordering::SeqCst) {
            Self::unanswered(deadline).await;
            let n = self.attempts.fetch_add(1, Ordering::SeqCst);
            return Err(UsageError::Lost(AttemptId(n)));
        }
        self.applied.lock().unwrap().extend_from_slice(records);
        Ok(())
    }

    fn applied(&self) -> Vec<(String, i64, i64)> {
        let mut got: Vec<_> = self
            .applied
            .lock()
            .unwrap()
            .iter()
            .map(|r| (r.flag_set.clone(), r.last_used, r.count))
            .collect();
        got.sort_unstable();
        got
    }
}

impl UsageSink for Store {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let deadline = later(IO_TIMEOUT);
        Box::pin(self.write(records, deadline))
    }

    fn export_by<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let deadline = deadline.min(later(IO_TIMEOUT));
        Box::pin(self.write(records, deadline))
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async {
            if self.silent.load(Ordering::SeqCst) {
                Self::unanswered(later(IO_TIMEOUT)).await;
                return Settlement::Unknown;
            }
            Settlement::NotApplied
        })
    }
}

fn count(ledger: &UsageLedger, flag_set: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once("f"))
        .count("f", now);
}

#[tokio::test(start_paused = true)]
async fn one_flush_of_a_silent_store_is_bounded_and_every_count_lands_once_in_its_hour() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let store = Arc::new(Store::default());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Store>::clone(&store),
        FlushSettings::default(),
    );
    let sets = ["a", "b", "c", "d"];
    store.silent.store(true, Ordering::SeqCst);
    for hour in [3_600, 7_200, 10_800] {
        for set in sets {
            count(&ledger, set, hour);
        }
        tokio::time::timeout(Duration::from_secs(32), flusher.flush(&TimerWaiter))
            .await
            .expect("one flush of all flag sets ends within the bound");
        let state = flusher.state();
        assert_eq!(
            (state.last_error, state.usage_dropped),
            ("timeout", 0),
            "at {hour}"
        );
        assert!(state.last_error_at.is_some(), "at {hour}");
    }
    assert_eq!(flusher.stats().failed_flushes(), 3);
    assert_eq!(flusher.owed_count(), 12, "all kept");

    store.silent.store(false, Ordering::SeqCst);
    flusher.flush(&TimerWaiter).await;
    flusher.flush(&TimerWaiter).await;
    let want: Vec<(String, i64, i64)> = sets
        .iter()
        .flat_map(|set| [3_600, 7_200, 10_800].map(|hour| ((*set).to_owned(), hour, 1)))
        .collect();
    assert_eq!(store.applied(), want);
    let state = flusher.state();
    assert_eq!((state.last_error, state.last_error_at), ("none", None));
    assert_eq!(state.flush_failures, 3);
    assert_eq!(flusher.owed_count(), 0);
    assert_eq!(log.lines_with("the export failed"), 1, "one WARN");
    assert_eq!(log.lines_with("the exporter exports again"), 1, "one INFO");
}

/// Every attempt takes eight seconds and then fails.
#[derive(Default)]
struct Slow(AtomicU32);

impl UsageSink for Slow {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Store::unanswered(later(Duration::from_secs(8))).await;
            Err(UsageError::Unavailable)
        })
    }
}

#[tokio::test(start_paused = true)]
async fn max_elapsed_counts_the_time_of_the_attempts() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(Slow::default());
    let settings = FlushSettings {
        retry: RetrySettings {
            max_attempts: 10,
            max_elapsed: Duration::from_secs(20),
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Slow>::clone(&sink),
        settings,
    );
    count(&ledger, "s", 100);
    flusher.flush(&TimerWaiter).await;
    // 8 s, 0.2 s, 8 s, 0.4 s, 8 s: the third attempt ends past the 20 s
    assert_eq!(sink.0.load(Ordering::SeqCst), 3);
    assert_eq!(flusher.state().last_error, "other");
}

/// Every write takes twenty seconds: one fits in a flush, the next is cut by its deadline.
#[derive(Default)]
struct OneInTime(Mutex<Vec<String>>);

impl UsageSink for OneInTime {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async {
            Store::unanswered(later(Duration::from_secs(20))).await;
            let set = records.first().map(|r| r.flag_set.clone());
            self.0.lock().unwrap().extend(set);
            Ok(())
        })
    }
}

/// Go `sendOrder`: a store too slow for all flag sets in one flush does not leave the same ones out every time.
#[tokio::test(start_paused = true)]
async fn a_flag_set_the_last_flush_did_not_reach_is_sent_first() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(OneInTime::default());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<OneInTime>::clone(&sink),
        FlushSettings::default(),
    );
    for round in 0..3 {
        for set in ["a", "b", "c"] {
            count(&ledger, set, round);
        }
        flusher.flush(&TimerWaiter).await;
    }
    assert_eq!(*sink.0.lock().unwrap(), ["a", "c", "b"]);
}
