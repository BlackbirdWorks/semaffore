//! A usage store that stops answering: the flush ends, the operator is told once, and no count is lost or doubled. The
//! clock is paused: the times below are virtual.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{
    AttemptId, BoxFuture, Settlement, TimerWaiter, UsageError, UsageRecord, UsageSink,
};
use semaffore_testhelpers::{FixedClock, capture_logs};
use semaffore_usage::{FlushSettings, Flusher, OnExhausted, RetrySettings, UsageLedger};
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
        self.applied.lock().extend_from_slice(records);
        Ok(())
    }

    fn applied(&self) -> Vec<(String, i64, i64)> {
        let mut got: Vec<_> = self
            .applied
            .lock()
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

#[rstest]
#[tokio::test(start_paused = true)]
async fn one_flush_of_a_silent_store_is_bounded_and_every_count_lands_once_in_its_hour() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let store = Arc::new(Store::default());
    // after every use counted below: no last use is later than this clock
    let now = Timestamp::from_second(86_400).unwrap();
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Store>::clone(&store),
        FlushSettings::default(),
    )
    .with_clock(Arc::new(FixedClock(now)));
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
        assert_eq!(state.last_error_at, Some(now), "at {hour}");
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

#[rstest]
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
            self.written.lock().extend(set);
            Ok(())
        })
    }
}

/// Go `sendOrder`: a store too slow for all flag sets in one flush leaves none of them out for good.
#[rstest]
#[case::two_sets(&[("a", 1), ("b", 1)], &["a", "b", "a", "b"])]
#[case::three_sets(&[("a", 1), ("b", 1), ("c", 1)], &["a", "b", "c", "a", "b", "c"])]
#[case::four_sets(&[("a", 1), ("b", 1), ("c", 1), ("d", 1)], &["a", "b", "c", "d", "a", "b", "c", "d"])]
#[case::a_set_of_two_chunks_does_not_keep_the_flush_to_itself(&[("a", 501), ("b", 1)], &["a", "b", "a", "b"])]
#[tokio::test(start_paused = true)]
async fn every_flag_set_of_a_slow_store_is_written_in_turn(
    // The flag sets and how many flags each has.
    #[case] sets: &[(&str, usize)],
    #[case] want: &[&str],
) {
    let ledger = Arc::new(UsageLedger::new());
    let sink = OneInTime::new(20_000);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<OneInTime>::clone(&sink),
        FlushSettings::default(),
    );
    for round in (0..).take(want.len()) {
        for (set, flags) in sets {
            let names: Vec<String> = (0..*flags).map(|n| format!("f{n:03}")).collect();
            let held = ledger.retain(set, names.iter().map(String::as_str));
            for name in &names {
                held.count(name, round);
            }
        }
        flusher.flush(&TimerWaiter).await;
    }
    assert_eq!(*sink.written.lock(), want);
}

/// `onExhausted: drop`: a slow flush that ends between two batches drops nothing, and the warning says so.
#[rstest]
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
            self.applied.lock().push(set);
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

#[rstest]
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
            *sink.applied.lock(),
            vec!["b"; usize::try_from(round).unwrap()],
            "flush {round}"
        );
        assert_eq!(flusher.state().last_error, "timeout", "flush {round}");
    }
}

#[rstest]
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

/// A store that refuses the first write as read-only and then stops answering.
#[derive(Default)]
struct ReadOnlyThenSilent(AtomicU32);

impl UsageSink for ReadOnlyThenSilent {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let first = self.0.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if first {
                return Err(UsageError::ReadOnly);
            }
            Store::unanswered(later(IO_TIMEOUT)).await;
            Err(UsageError::Unavailable)
        })
    }
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_silent_store_after_a_read_only_refusal_is_told_and_named_a_timeout() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(ReadOnlyThenSilent::default()),
        FlushSettings::default(),
    );
    count(&ledger, "a", 100);
    flusher.flush(&TimerWaiter).await;
    assert_eq!(flusher.state().last_error, "readOnly");
    assert_eq!(log.lines_with("the export failed"), 0, "has its own line");
    for round in 1..=3 {
        flusher.flush(&TimerWaiter).await;
        assert_eq!(flusher.state().last_error, "timeout", "flush {round}");
        assert_eq!(log.lines_with("the export failed"), 1, "flush {round}");
    }
    assert_eq!(
        (flusher.owed_count(), flusher.state().usage_dropped),
        (1, 0)
    );
}

/// Every write takes the given time; a write that ends is applied.
struct Steady {
    takes: Duration,
    applied: Mutex<Vec<UsageRecord>>,
}

impl Steady {
    fn new(takes: u64) -> Arc<Self> {
        Arc::new(Self {
            takes: Duration::from_secs(takes),
            applied: Mutex::default(),
        })
    }

    /// The uses applied to flags `from..to` of flag set `s`.
    fn uses(&self, from: usize, to: usize) -> i64 {
        let names: Vec<String> = (from..to).map(|n| format!("f{n:04}")).collect();
        self.applied
            .lock()
            .iter()
            .filter(|r| r.flag_set == "s" && names.contains(&r.flag))
            .map(|r| r.count)
            .sum()
    }
}

impl UsageSink for Steady {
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
            self.applied.lock().extend_from_slice(records);
            Ok(())
        })
    }
}

fn count_many(ledger: &UsageLedger, flag_set: &str, flags: usize, now: i64) {
    let names: Vec<String> = (0..flags).map(|n| format!("f{n:04}")).collect();
    let held = ledger.retain(flag_set, names.iter().map(String::as_str));
    for name in &names {
        held.count(name, now);
    }
}

/// Four chunks of which three fit into one flush, all used again in each interval: the fourth is where the next
/// flush of its set starts.
#[rstest]
#[case::alone(false)]
#[case::beside_another_set(true)]
#[tokio::test(start_paused = true)]
async fn the_last_chunk_of_a_large_flag_set_is_written_by_the_second_flush(#[case] other: bool) {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Steady::new(8);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Steady>::clone(&sink),
        FlushSettings::default(),
    );
    for round in 1..=2 {
        count_many(&ledger, "s", 2_000, round);
        if other {
            count(&ledger, "t", round);
        }
        flusher.flush(&TimerWaiter).await;
    }
    // both uses of each of the last 500 flags, each once
    assert_eq!(sink.uses(1_500, 2_000), 1_000);
    assert_eq!(flusher.state().usage_dropped, 0);
}

/// `onExhausted: drop` drops when the retries of the entry are over, not because the flush ran out of time (Go
/// `exportBatch`: a retry that the end of the flush stops keeps the batch).
#[rstest]
#[case::budget_left(300, 0)]
#[case::max_elapsed_spent_by_the_cut_attempt(30, 1)]
#[tokio::test(start_paused = true)]
async fn a_chunk_cut_by_the_end_of_the_flush_is_dropped_only_when_the_retries_are_over(
    #[case] max_elapsed: u64,
    #[case] dropped: i64,
) {
    let ledger = Arc::new(UsageLedger::new());
    let settings = FlushSettings {
        retry: RetrySettings {
            max_elapsed: Duration::from_secs(max_elapsed),
            on_exhausted: OnExhausted::Drop,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let sink = Steady::new(20);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Steady>::clone(&sink),
        settings,
    );
    count(&ledger, "a", 100);
    count(&ledger, "b", 100);
    flusher.flush(&TimerWaiter).await;
    assert_eq!(flusher.state().usage_dropped, dropped);
    flusher.flush(&TimerWaiter).await;
    let written = i64::try_from(sink.applied.lock().len()).unwrap();
    assert_eq!(written, 2_i64.saturating_sub(dropped));
    assert_eq!(flusher.owed_count(), 0);
}

/// The last flush at shutdown is over when the drain window is: a question that gets no answer takes a share of the
/// window, not of the longer bound of a flush.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_hung_question_at_shutdown_leaves_the_healthy_flag_sets_the_drain_window() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(OneHung::default());
    sink.silent.store(true, Ordering::SeqCst);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<OneHung>::clone(&sink),
        FlushSettings::default(),
    );
    count(&ledger, "a", 1);
    flusher.flush(&TimerWaiter).await;
    count(&ledger, "b", 2);
    let stopped = CancellationToken::new();
    stopped.cancel();
    flusher.run(&TimerWaiter, stopped).await;
    assert_eq!(*sink.applied.lock(), vec!["b"]);
    assert_eq!(
        (flusher.owed_count(), flusher.state().usage_dropped),
        (1, 0)
    );
}

/// The writes of flag set `a` get no answer until it is healed; with `marked` their outcome can be asked about.
struct HungSet {
    marked: bool,
    healed: AtomicBool,
    applied: Mutex<Vec<(String, i64)>>,
}

impl UsageSink for HungSet {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async {
            let first = records.first().unwrap();
            if first.flag_set == "a" && !self.healed.load(Ordering::SeqCst) {
                Store::unanswered(later(IO_TIMEOUT)).await;
                return Err(if self.marked {
                    UsageError::Lost(AttemptId(1))
                } else {
                    UsageError::Unavailable
                });
            }
            let uses = records.iter().map(|r| (r.flag_set.clone(), r.last_used));
            self.applied.lock().extend(uses);
            Ok(())
        })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async {
            if self.healed.load(Ordering::SeqCst) {
                return Settlement::NotApplied;
            }
            Store::unanswered(later(IO_TIMEOUT)).await;
            Settlement::Unknown
        })
    }
}

/// One flag set that the store never answers: the others are written within two flushes, nothing is dropped, every
/// count lands once, and the failure and its end are told once each.
#[rstest]
#[case::unmarked(false)]
#[case::marked(true)]
#[tokio::test(start_paused = true)]
async fn one_unanswered_flag_set_leaves_the_others_written_within_two_flushes(
    #[case] marked: bool,
) {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(HungSet {
        marked,
        healed: AtomicBool::new(false),
        applied: Mutex::default(),
    });
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<HungSet>::clone(&sink),
        FlushSettings::default(),
    );
    for round in 1..=4_i64 {
        for set in ["a", "b", "c"] {
            // an hour apart, so each round stays a record of its own
            count(&ledger, set, round.saturating_mul(3600));
        }
        flusher.flush(&TimerWaiter).await;
        let healthy = sink.applied.lock().len();
        let due = usize::try_from(round.saturating_sub(1))
            .unwrap()
            .saturating_mul(2);
        assert!(healthy >= due, "marked {marked}, flush {round}: {healthy}");
    }
    sink.healed.store(true, Ordering::SeqCst);
    flusher.flush(&TimerWaiter).await;
    flusher.flush(&TimerWaiter).await;
    let mut got = sink.applied.lock().clone();
    got.sort_unstable();
    let want: Vec<(String, i64)> = ["a", "b", "c"]
        .iter()
        .flat_map(|set| [1_i64, 2, 3, 4].map(|hour| ((*set).to_owned(), hour.saturating_mul(3600))))
        .collect();
    assert_eq!(got, want, "marked {marked}");
    assert_eq!(
        (flusher.owed_count(), flusher.state().usage_dropped),
        (0, 0)
    );
    assert_eq!(log.lines_with("the export failed"), 1, "marked {marked}");
    assert_eq!(
        log.lines_with("the exporter exports again"),
        1,
        "marked {marked}"
    );
}

/// Every write of flag set `a` sends nothing and ends at the deadline it is given.
#[derive(Default)]
struct NeverA(Mutex<Vec<String>>);

impl UsageSink for NeverA {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        self.export_by(records, index, later(IO_TIMEOUT))
    }

    fn export_by<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            let set = records.first().map(|r| r.flag_set.clone()).unwrap();
            if set == "a" {
                Store::unanswered(deadline).await;
                return Err(UsageError::Unavailable);
            }
            self.0.lock().push(set);
            Ok(())
        })
    }
}

/// Go `markSlow`, `sendOrder`: a flag set whose write ran out the flush goes last until it is written, so the others
/// are written in every flush after.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flag_set_whose_write_hangs_goes_last() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(NeverA::default());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<NeverA>::clone(&sink),
        FlushSettings::default(),
    );
    for round in 1..=5 {
        count(&ledger, "a", round);
        count(&ledger, "b", round);
        flusher.flush(&TimerWaiter).await;
    }
    // the first flush is spent on `a`; `b` gets the records of every flush from the second on
    assert_eq!(sink.0.lock().len(), 4);
}

/// The first write of flag set `a` loses its answer just before the flush ends; the first of `b` gets what is left and
/// runs it out. `order` holds the flag set of every write.
#[derive(Default)]
struct Remainder {
    order: Mutex<Vec<String>>,
}

impl UsageSink for Remainder {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        self.export_by(records, index, later(IO_TIMEOUT))
    }

    fn export_by<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            let set = records.first().map(|r| r.flag_set.clone()).unwrap();
            let first = {
                let mut order = self.order.lock();
                let first = !order.contains(&set);
                order.push(set.clone());
                first
            };
            if !first {
                return Ok(());
            }
            if set == "a" {
                let late = deadline.checked_sub(Duration::from_millis(1)).unwrap();
                tokio::time::sleep_until(late).await;
                return Err(UsageError::Lost(AttemptId(1)));
            }
            Store::unanswered(deadline).await;
            Err(UsageError::Unavailable)
        })
    }
}

/// A flag set that only got what was left of a flush is not slow: it keeps the first turn of the next one.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flag_set_that_got_the_rest_of_a_flush_is_not_slow() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(Remainder::default());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Remainder>::clone(&sink),
        FlushSettings::default(),
    );
    count(&ledger, "a", 1);
    count(&ledger, "b", 2);
    flusher.flush(&TimerWaiter).await;
    flusher.flush(&TimerWaiter).await;
    assert_eq!(*sink.order.lock(), ["a", "b", "b", "a"]);
}

/// `#585`: a configured `retry.maxElapsed` above 30 s raises the flush timeout so retries are not cut at 30 s.
#[rstest]
#[tokio::test(start_paused = true)]
async fn max_elapsed_above_thirty_seconds_is_honored_from_exporter() {
    let text = "version: 2\nconnections: {v: {type: valkey, addresses: ['localhost:6379']}, fs: {type: file, path: .}}\n\
         exporters: {u: {kind: valkey, eventType: usage, connection: v, retry: {maxAttempts: 10, maxElapsed: 90s}}}\n\
         flags: {sources: [{connection: fs, key: a.json}]}\n";
    let bootstrap =
        semaffore_config::Bootstrap::from_yaml_with(text, &semaffore_config::Overrides::default())
            .unwrap();
    let settings = FlushSettings::from_exporter(&bootstrap.exporters["u"]).unwrap();
    assert_eq!(settings.timeout, Duration::from_secs(90));
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(Slow::default());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Slow>::clone(&sink),
        settings,
    );
    count(&ledger, "s", 100);
    flusher.flush(&TimerWaiter).await;
    // 8s * 9 attempts + backoffs (0.2 + 0.4 + 0.8 + 1.6 + 3.2 + 5 + 5 + 5 = 21.2s) fits in 90s, far past the old 30s cap (3 attempts).
    assert_eq!(sink.0.load(Ordering::SeqCst), 9);
}

/// Cancelling `stop` while a periodic flush waits to retry ends the wait promptly so the final shutdown flush runs.
#[rstest]
#[tokio::test(start_paused = true)]
async fn shutdown_cancels_long_retry_wait_and_runs_final_flush() {
    struct FailAThenWriteB {
        tried_a: Arc<tokio::sync::Notify>,
        wrote_b: AtomicBool,
    }
    impl UsageSink for FailAThenWriteB {
        fn kind(&self) -> &'static str {
            "valkey"
        }
        fn export<'a>(
            &'a self,
            records: &'a [UsageRecord],
            _index: usize,
        ) -> BoxFuture<'a, Result<(), UsageError>> {
            let set = records.first().map(|r| r.flag_set.clone()).unwrap();
            Box::pin(async move {
                if set == "a" {
                    self.tried_a.notify_one();
                    return Err(UsageError::Unavailable);
                }
                self.wrote_b.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }
    let ledger = Arc::new(UsageLedger::new());
    let tried_a = Arc::new(tokio::sync::Notify::new());
    let sink = Arc::new(FailAThenWriteB {
        tried_a: Arc::clone(&tried_a),
        wrote_b: AtomicBool::new(false),
    });
    let settings = FlushSettings {
        interval: Duration::from_secs(1),
        timeout: Duration::from_secs(90),
        drain_timeout: Duration::from_secs(5),
        retry: RetrySettings {
            max_attempts: 10,
            initial_backoff: Duration::from_secs(30),
            max_backoff: Duration::from_secs(30),
            max_elapsed: Duration::from_secs(90),
            on_exhausted: OnExhausted::Keep,
        },
        ..FlushSettings::default()
    };
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<FailAThenWriteB>::clone(&sink),
        settings,
    ));
    count(&ledger, "a", 10);
    let stop = CancellationToken::new();
    let run = {
        let flusher = Arc::clone(&flusher);
        let stop = stop.clone();
        tokio::spawn(async move { flusher.run(&TimerWaiter, stop).await })
    };
    tried_a.notified().await;
    count(&ledger, "b", 10);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .unwrap()
        .unwrap();
    assert!(sink.wrote_b.load(Ordering::SeqCst));
}

/// Cancelling `stop` between two chunks of a healthy periodic flush does not count or log a failure.
#[rstest]
#[tokio::test(start_paused = true)]
async fn shutdown_mid_healthy_flush_does_not_report_failure() {
    struct CancelAfterFirst {
        stop: CancellationToken,
        calls: std::sync::atomic::AtomicUsize,
    }
    impl UsageSink for CancelAfterFirst {
        fn kind(&self) -> &'static str {
            "valkey"
        }
        fn export<'a>(
            &'a self,
            records: &'a [UsageRecord],
            _index: usize,
        ) -> BoxFuture<'a, Result<(), UsageError>> {
            let first = records.first().map(|r| r.flag_set.clone()).unwrap();
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if first == "a" {
                    self.stop.cancel();
                }
                Ok(())
            })
        }
    }
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let stop = CancellationToken::new();
    let sink = Arc::new(CancelAfterFirst {
        stop: stop.clone(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let settings = FlushSettings {
        interval: Duration::from_secs(1),
        timeout: Duration::from_secs(30),
        drain_timeout: Duration::from_secs(5),
        ..FlushSettings::default()
    };
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<CancelAfterFirst>::clone(&sink),
        settings,
    ));
    count(&ledger, "a", 10);
    count(&ledger, "b", 10);
    let flusher_task = Arc::clone(&flusher);
    let run = tokio::spawn(async move { flusher_task.run(&TimerWaiter, stop).await });
    run.await.unwrap();
    assert_eq!(sink.calls.load(Ordering::SeqCst), 2);
    assert_eq!(flusher.state().flush_failures, 0);
    assert_eq!(log.lines_with("the export failed"), 0);
    assert_eq!(log.lines_with("the exporter exports again"), 0);
}

/// The writes of flag sets `a` and `b` fail the given times and then pass, as do those of any other set; the stop is
/// cancelled at one write.
struct CutAfterFailure {
    failures: Mutex<[u32; 2]>,
    /// The flag set and the failures it has left at the write that cancels the stop.
    cancel_at: (&'static str, u32),
    stop: CancellationToken,
}

impl UsageSink for CutAfterFailure {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let set = records.first().map_or("", |r| r.flag_set.as_str());
        let mut failures = self.failures.lock();
        let [a, b] = &mut *failures;
        let mut none = 0;
        let left = match set {
            "a" => a,
            "b" => b,
            _ => &mut none,
        };
        if self.cancel_at == (set, *left) {
            self.stop.cancel();
        }
        let result = if *left == 0 {
            Ok(())
        } else {
            *left = left.saturating_sub(1);
            Err(UsageError::Unavailable)
        };
        drop(failures);
        Box::pin(async move { result })
    }
}

/// A flag set that failed with its attempts spent is told, and starts an outage, when a stop then cuts the rest of the
/// flush. The last flush at shutdown writes all, so it ends that outage.
#[rstest]
#[case::in_the_retry_wait_of_the_next_set([2, 1], ("b", 1))]
#[case::between_two_chunks([2, 0], ("b", 0))]
#[tokio::test(start_paused = true)]
async fn a_failure_before_the_cut_of_a_stop_is_told(
    #[case] failures: [u32; 2],
    #[case] cancel_at: (&'static str, u32),
) {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let stop = CancellationToken::new();
    let sink = Arc::new(CutAfterFailure {
        failures: Mutex::new(failures),
        cancel_at,
        stop: stop.clone(),
    });
    let settings = FlushSettings {
        interval: Duration::from_secs(1),
        retry: RetrySettings {
            max_attempts: 2,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let flusher = Flusher::new("usage", Arc::clone(&ledger), sink, settings);
    for set in ["a", "b", "c"] {
        count(&ledger, set, 10);
    }
    tokio::time::timeout(
        semaffore_testhelpers::test_timeout(),
        flusher.run(&TimerWaiter, stop),
    )
    .await
    .unwrap();
    assert_eq!(
        (
            flusher.state().flush_failures,
            log.lines_with("the export failed"),
            log.lines_with("the exporter exports again"),
            flusher.owed_count(),
        ),
        (1, 1, 1, 0),
        "{}",
        log.text()
    );
}
