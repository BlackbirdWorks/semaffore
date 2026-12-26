//! A usage store that stops answering: the flush ends, the operator is told once, and no count is lost or doubled. The
//! clock is paused: the times below are virtual.

#![cfg(test)]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::{
    AttemptId, BoxFuture, FlushSettings, Flusher, OnExhausted, RetrySettings, Settlement,
    TimerWaiter, UsageError, UsageLedger, UsageRecord, UsageSink,
};
use semaffore_testhelpers::{FixedClock, capture_logs};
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
    )
    .with_clock(Arc::new(FixedClock(Timestamp::UNIX_EPOCH)));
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
        assert_eq!(
            state.last_error_at,
            Some(Timestamp::UNIX_EPOCH),
            "at {hour}"
        );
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

/// Every write takes the given time; the flag set of each write that ended is kept.
struct OneInTime {
    takes: Duration,
    written: Mutex<Vec<String>>,
}

impl OneInTime {
    fn new(takes: u64) -> Arc<Self> {
        Arc::new(Self {
            takes: Duration::from_millis(takes),
            written: Mutex::default(),
        })
    }
}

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
            Store::unanswered(later(self.takes)).await;
            let set = records.first().map(|r| r.flag_set.clone());
            self.written.lock().unwrap().extend(set);
            Ok(())
        })
    }
}

/// Go `sendOrder`: a store too slow for all flag sets in one flush leaves none of them out for good.
#[tokio::test(start_paused = true)]
async fn every_flag_set_of_a_slow_store_is_written_in_turn() {
    struct Case {
        name: &'static str,
        /// The flag sets and how many flags each has.
        sets: &'static [(&'static str, usize)],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "two sets",
            sets: &[("a", 1), ("b", 1)],
            want: &["a", "b", "a", "b"],
        },
        Case {
            name: "three sets",
            sets: &[("a", 1), ("b", 1), ("c", 1)],
            want: &["a", "b", "c", "a", "b", "c"],
        },
        Case {
            name: "four sets",
            sets: &[("a", 1), ("b", 1), ("c", 1), ("d", 1)],
            want: &["a", "b", "c", "d", "a", "b", "c", "d"],
        },
        Case {
            name: "a set of two chunks does not keep the flush to itself",
            sets: &[("a", 501), ("b", 1)],
            want: &["a", "b", "a", "b"],
        },
    ];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let sink = OneInTime::new(20_000);
        let flusher = Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::<OneInTime>::clone(&sink),
            FlushSettings::default(),
        );
        for round in (0..).take(case.want.len()) {
            for (set, flags) in case.sets {
                let names: Vec<String> = (0..*flags).map(|n| format!("f{n:03}")).collect();
                let held = ledger.retain(set, names.iter().map(String::as_str));
                for name in &names {
                    held.count(name, round);
                }
            }
            flusher.flush(&TimerWaiter).await;
        }
        assert_eq!(*sink.written.lock().unwrap(), case.want, "{}", case.name);
    }
}

/// `onExhausted: drop`: a slow flush that ends between two batches drops nothing, and the warning says so.
#[tokio::test(start_paused = true)]
async fn a_warning_that_says_dropped_is_told_only_when_counts_were_dropped() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let settings = FlushSettings {
        retry: RetrySettings {
            on_exhausted: OnExhausted::Drop,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        OneInTime::new(30_500),
        settings,
    );
    count(&ledger, "a", 100);
    count(&ledger, "b", 100);
    flusher.flush(&TimerWaiter).await;
    assert_eq!(flusher.state().usage_dropped, 0);
    assert_eq!(log.lines_with("a batch is dropped"), 0);
    assert_eq!(log.lines_with("a batch is kept"), 1);
}

/// The first write of flag set `a` loses its answer; the question about it gets no answer while the store is silent.
#[derive(Default)]
struct OneHung {
    silent: AtomicBool,
    lost: AtomicBool,
    applied: Mutex<Vec<String>>,
}

impl UsageSink for OneHung {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async {
            let set = records.first().map(|r| r.flag_set.clone()).unwrap();
            if set == "a" && !self.lost.swap(true, Ordering::SeqCst) {
                return Err(UsageError::Lost(AttemptId(1)));
            }
            self.applied.lock().unwrap().push(set);
            Ok(())
        })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async {
            if self.silent.load(Ordering::SeqCst) {
                Store::unanswered(later(IO_TIMEOUT)).await;
                return Settlement::Unknown;
            }
            Settlement::Applied
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_hung_question_about_a_lost_answer_holds_back_its_flag_set_only() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(OneHung::default());
    sink.silent.store(true, Ordering::SeqCst);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<OneHung>::clone(&sink),
        FlushSettings::default(),
    );
    for round in 1..=4 {
        count(&ledger, "a", i64::from(round));
        count(&ledger, "b", i64::from(round));
        flusher.flush(&TimerWaiter).await;
        assert_eq!(
            *sink.applied.lock().unwrap(),
            vec!["b"; usize::try_from(round).unwrap()],
            "flush {round}"
        );
        assert_eq!(flusher.state().last_error, "timeout", "flush {round}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_recovery_that_only_settles_a_lost_answer_is_told_and_clears_the_error() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(OneHung::default());
    sink.silent.store(true, Ordering::SeqCst);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<OneHung>::clone(&sink),
        FlushSettings::default(),
    );
    count(&ledger, "a", 100);
    flusher.flush(&TimerWaiter).await;
    assert_eq!(flusher.state().last_error, "timeout");

    sink.silent.store(false, Ordering::SeqCst);
    flusher.flush(&TimerWaiter).await;
    flusher.flush(&TimerWaiter).await;
    let state = flusher.state();
    assert_eq!((state.last_error, state.last_error_at), ("none", None));
    assert_eq!((state.usage_dropped, flusher.owed_count()), (0, 0));
    assert_eq!(log.lines_with("the exporter exports again"), 1);
}
