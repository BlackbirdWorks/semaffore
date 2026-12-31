//! The methods of `Flusher` and `FlushStats` that a test reads: one table for each.

use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{FLAGS_PER_CHUNK, FlushSettings, Flusher, UsageError, UsageLedger, UsageSink};
use semaffore_testhelpers::{FixedClock, ManualWaiter, MemoryUsageSink, count};

/// A flusher on a sink that answers its writes as scripted and takes them after that.
fn scripted(script: &[UsageError]) -> (Arc<UsageLedger>, Flusher) {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    sink.script(script.iter().map(|error| Err(*error)));
    let flusher = Flusher::new("usage", Arc::clone(&ledger), sink, FlushSettings::default());
    (ledger, flusher)
}

fn used(ledger: &Arc<UsageLedger>, set: &str, flag: &str, times: u32) {
    for at in 0..times {
        count(ledger, set, flag, i64::from(at));
    }
}

#[rstest]
#[case::none(0, 0)]
#[case::one(1, 1)]
#[case::three_with_nothing_to_send(3, 3)]
#[tokio::test]
async fn flushes(#[case] calls: u32, #[case] want: u64) {
    let (_ledger, flusher) = scripted(&[]);
    for _ in 0..calls {
        flusher.flush(&ManualWaiter::new()).await;
    }
    assert_eq!(flusher.stats().flushes(), want);
}

#[rstest]
#[case::nothing_counted(&[], 0)]
#[case::one_flag_set(&[("a", 3)], 1)]
#[case::one_flag_over_a_chunk(&[("a", FLAGS_PER_CHUNK + 1)], 2)]
#[case::three_flag_sets(&[("a", 1), ("b", 1), ("c", 1)], 3)]
#[tokio::test]
async fn chunks(#[case] sets: &[(&str, usize)], #[case] want: u64) {
    let (ledger, flusher) = scripted(&[]);
    for (set, flags) in sets {
        for n in 0..*flags {
            used(&ledger, set, &format!("flag-{n}"), 1);
        }
    }
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(flusher.stats().chunks(), want);
}

#[rstest]
#[case::the_uses_and_not_the_records(&[], 5)]
#[case::nothing_the_sink_refused(&[UsageError::Refused], 0)]
#[tokio::test]
async fn written(#[case] script: &[UsageError], #[case] want: i64) {
    let (ledger, flusher) = scripted(script);
    used(&ledger, "s", "a", 3);
    used(&ledger, "s", "b", 2);
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(flusher.stats().written(), want);
}

/// Each flush finds one new use and the next scripted answer.
#[rstest]
#[case::delivered(&[], 0)]
#[case::one_refusal(&[UsageError::Refused], 1)]
#[case::two_refusals(&[UsageError::Refused, UsageError::Refused], 2)]
#[tokio::test]
async fn failed_flushes(#[case] script: &[UsageError], #[case] want: u64) {
    let (ledger, flusher) = scripted(script);
    for _ in 0..3 {
        used(&ledger, "s", "a", 1);
        flusher.flush(&ManualWaiter::new()).await;
    }
    assert_eq!(flusher.stats().failed_flushes(), want);
}

#[rstest]
#[case::delivered(&[], 0)]
#[case::another_refusal(&[UsageError::Refused], 0)]
#[case::a_read_only_endpoint(&[UsageError::ReadOnly], 1)]
#[case::read_only_twice(&[UsageError::ReadOnly, UsageError::ReadOnly], 2)]
#[tokio::test]
async fn read_only(#[case] script: &[UsageError], #[case] want: u64) {
    let (ledger, flusher) = scripted(script);
    used(&ledger, "s", "a", 1);
    for _ in 0..2 {
        flusher.flush(&ManualWaiter::new()).await;
    }
    assert_eq!(flusher.stats().read_only(), want);
}

#[rstest]
#[case::delivered(&[], 0)]
#[case::kept_for_a_read_only_endpoint(&[UsageError::ReadOnly], 5)]
#[case::given_up_when_refused_for_good(&[UsageError::Refused], 0)]
#[tokio::test]
async fn owed_count(#[case] script: &[UsageError], #[case] want: i64) {
    let (ledger, flusher) = scripted(script);
    used(&ledger, "s", "a", 5);
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(flusher.owed_count(), want);
}

/// What the state says after one flush of two uses of one flag: the last error, the records queued, the uses lost and
/// dropped, and the flushes that failed.
#[rstest]
#[case::delivered(&[], ("none", 0, 0, 0, 0))]
#[case::a_read_only_endpoint(&[UsageError::ReadOnly], ("readOnly", 1, 0, 0, 1))]
#[case::a_batch_refused_for_good(&[UsageError::Refused], ("other", 0, 2, 2, 1))]
#[tokio::test]
async fn state(#[case] script: &[UsageError], #[case] want: (&str, u64, i64, i64, u64)) {
    let (ledger, flusher) = scripted(script);
    used(&ledger, "s", "a", 2);
    flusher.flush(&ManualWaiter::new()).await;
    let state = flusher.state();
    assert_eq!(
        (
            state.last_error,
            state.queued,
            state.usage_lost,
            state.usage_dropped,
            state.flush_failures
        ),
        want
    );
}

#[rstest]
#[case::not_stopped(false, "running")]
#[case::stopped(true, "stopped")]
fn stopped(#[case] stop: bool, #[case] want: &str) {
    let (_ledger, flusher) = scripted(&[]);
    if stop {
        flusher.stopped();
    }
    assert_eq!(flusher.state().state, want);
}

/// Each call counts one failed flush that panicked.
#[rstest]
#[case::never(0, ("none", 0))]
#[case::once(1, ("panic", 1))]
#[case::twice(2, ("panic", 2))]
fn recover(#[case] calls: u32, #[case] want: (&str, u64)) {
    let (_ledger, flusher) = scripted(&[]);
    for _ in 0..calls {
        flusher.recover();
    }
    let state = flusher.state();
    assert_eq!((state.last_error, state.flush_failures), want);
}

#[rstest]
#[case::seven_seconds(Duration::from_secs(7))]
#[case::a_quarter_of_a_second(Duration::from_millis(250))]
fn drain_timeout(#[case] drain: Duration) {
    let settings = FlushSettings {
        drain_timeout: drain,
        ..FlushSettings::default()
    };
    let sink = Arc::new(MemoryUsageSink::new());
    let flusher = Flusher::new("usage", Arc::new(UsageLedger::new()), sink, settings);
    assert_eq!(flusher.drain_timeout(), drain);
}

/// Two exporters of one ledger: a use counted once reaches the sink of each one that flushes.
#[rstest]
#[case::the_first_flushes(true, false, [Some(1), None])]
#[case::the_other_flushes(false, true, [None, Some(1)])]
#[case::both_flush(true, true, [Some(1), Some(1)])]
#[tokio::test]
async fn another(
    #[case] first_flushes: bool,
    #[case] second_flushes: bool,
    #[case] want: [Option<i64>; 2],
) {
    let ledger = Arc::new(UsageLedger::new());
    let sinks = [(); 2].map(|()| Arc::new(MemoryUsageSink::new()));
    let [one, two] = sinks.clone().map(|sink| -> Arc<dyn UsageSink> { sink });
    let first = Flusher::new("a", Arc::clone(&ledger), one, FlushSettings::default());
    let second = first.another("b", two, FlushSettings::default());
    used(&ledger, "s", "f", 1);
    if first_flushes {
        first.flush(&ManualWaiter::new()).await;
    }
    if second_flushes {
        second.flush(&ManualWaiter::new()).await;
    }
    let totals = sinks.map(|sink| {
        sink.totals()
            .get(&("s".to_owned(), "f".to_owned()))
            .copied()
    });
    assert_eq!(totals, want);
}

/// When the state says the last error happened: the time of the clock, and none without one or without an error.
#[rstest]
#[case::a_clock_dates_the_failure(true, &[UsageError::ReadOnly], Some(Timestamp::UNIX_EPOCH))]
#[case::no_clock(false, &[UsageError::ReadOnly], None)]
#[case::no_failure(true, &[], None)]
#[tokio::test]
async fn with_clock(
    #[case] clock: bool,
    #[case] script: &[UsageError],
    #[case] want: Option<Timestamp>,
) {
    let (ledger, mut flusher) = scripted(script);
    if clock {
        flusher = flusher.with_clock(Arc::new(FixedClock::epoch()));
    }
    used(&ledger, "s", "a", 1);
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(flusher.state().last_error_at, want);
}
