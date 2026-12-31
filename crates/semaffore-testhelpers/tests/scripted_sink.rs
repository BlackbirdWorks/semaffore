//! The scripted usage sink: one table for each public function.

use std::task::{Context, Waker};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{AttemptId, Settlement, UsageError, UsageRecord, UsageSink};
use semaffore_testhelpers::{ScriptedSink, within_test_timeout};

fn record(flag_set: &str) -> UsageRecord {
    UsageRecord {
        flag_set: flag_set.to_owned(),
        flag: "f".to_owned(),
        count: 1,
        last_used: 100,
    }
}

async fn answer(sink: &ScriptedSink, flag_set: &str, index: usize) -> Option<UsageError> {
    sink.export(&[record(flag_set)], index).await.err()
}

#[rstest]
#[tokio::test]
async fn new() {
    let sink = ScriptedSink::new();
    assert_eq!(answer(&sink, "s", 0).await, None);
    assert_eq!(
        (sink.kind(), sink.open_attempts(), sink.settle_calls()),
        ("valkey", 0, 0)
    );
}

#[rstest]
#[case::read_only(UsageError::ReadOnly)]
#[case::refused(UsageError::Refused)]
#[case::unavailable(UsageError::Unavailable)]
#[case::partly_refused(UsageError::PartlyRefused(2))]
#[tokio::test]
async fn fail(#[case] error: UsageError) {
    let sink = ScriptedSink::new();
    sink.fail(error);
    let got = [answer(&sink, "a", 0).await, answer(&sink, "b", 0).await];
    assert_eq!(got, [Some(error), Some(error)]);
    assert_eq!(sink.written(), Vec::new());
}

#[rstest]
#[case::none(0, [None, None, None])]
#[case::one(1, [Some(UsageError::Unavailable), None, None])]
#[case::two(2, [Some(UsageError::Unavailable), Some(UsageError::Unavailable), None])]
#[tokio::test]
async fn fail_next(#[case] count: u32, #[case] want: [Option<UsageError>; 3]) {
    let sink = ScriptedSink::new();
    sink.fail_next(count, UsageError::Unavailable);
    let mut got = [None; 3];
    for failed in &mut got {
        *failed = answer(&sink, "s", 0).await;
    }
    assert_eq!(got, want);
}

#[rstest]
#[case::the_named_set("a", Some(UsageError::Refused))]
#[case::another_set("b", None)]
#[tokio::test]
async fn fail_set(#[case] flag_set: &str, #[case] want: Option<UsageError>) {
    let sink = ScriptedSink::new();
    sink.fail_set("a", UsageError::Refused);
    assert_eq!(answer(&sink, flag_set, 0).await, want);
}

#[rstest]
#[tokio::test]
async fn recover() {
    let sink = ScriptedSink::new();
    sink.fail(UsageError::Refused);
    sink.fail_set("s", UsageError::ReadOnly);
    sink.recover();
    assert_eq!(answer(&sink, "s", 0).await, None);
}

#[rstest]
#[case::let_go_one_by_one(false)]
#[case::let_go_at_once(true)]
#[tokio::test]
async fn hold(#[case] all: bool) {
    let sink = ScriptedSink::new();
    let hold = sink.hold();
    let records = [record("s")];
    let mut export = sink.export(&records, 0);
    let first = export
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(first.is_pending());
    assert!(hold.arrived(1).await);
    assert_eq!(sink.written(), Vec::new());
    if all {
        hold.release_all();
    } else {
        hold.release(1);
    }
    let got = within_test_timeout("the held export", export).await;
    assert!(matches!(got, Ok(Ok(()))));
    assert_eq!(sink.written(), [record("s")]);
}

#[rstest]
#[case::at_once(None, Duration::ZERO)]
#[case::slow(Some(Duration::from_secs(8)), Duration::from_secs(8))]
#[tokio::test(start_paused = true)]
async fn takes(#[case] time: Option<Duration>, #[case] want: Duration) {
    let sink = ScriptedSink::new();
    if let Some(time) = time {
        sink.takes(time);
    }
    let started = tokio::time::Instant::now();
    assert_eq!(answer(&sink, "s", 0).await, None);
    assert_eq!(started.elapsed(), want);
}

#[rstest]
#[case::the_default(None, Settlement::NotApplied, 0)]
#[case::applied(Some(Settlement::Applied), Settlement::Applied, 0)]
#[case::expired(Some(Settlement::Expired), Settlement::Expired, 0)]
#[case::unknown_leaves_it_open(Some(Settlement::Unknown), Settlement::Unknown, 1)]
#[tokio::test]
async fn settles(#[case] set: Option<Settlement>, #[case] want: Settlement, #[case] open: usize) {
    let sink = ScriptedSink::new();
    if let Some(set) = set {
        sink.settles(set);
    }
    sink.fail(UsageError::Lost(AttemptId(7)));
    assert_eq!(
        answer(&sink, "s", 0).await,
        Some(UsageError::Lost(AttemptId(7)))
    );
    assert_eq!(sink.open_attempts(), 1);
    assert_eq!(sink.settle(AttemptId(7)).await, want);
    assert_eq!((sink.open_attempts(), sink.settle_calls()), (open, 1));
    sink.abandon(AttemptId(7));
    assert_eq!(sink.open_attempts(), 0);
}

#[rstest]
#[tokio::test]
async fn written() {
    let sink = ScriptedSink::new();
    sink.fail_set("b", UsageError::Unavailable);
    for set in ["a", "b", "c"] {
        answer(&sink, set, 0).await;
    }
    assert_eq!(sink.written(), [record("a"), record("c")]);
}

#[rstest]
#[tokio::test]
async fn chunks() {
    let sink = ScriptedSink::new();
    sink.fail_next(1, UsageError::Unavailable);
    answer(&sink, "a", 0).await;
    answer(&sink, "a", 1).await;
    assert!(sink.export(&[], 2).await.is_ok());
    let want = [("a", 0), ("a", 1), ("", 2)].map(|(set, index)| (set.to_owned(), index));
    assert_eq!(sink.chunks(), want);
}

#[rstest]
#[tokio::test]
async fn settle_calls() {
    let sink = ScriptedSink::new();
    sink.settle(AttemptId(1)).await;
    sink.settle(AttemptId(1)).await;
    assert_eq!(sink.settle_calls(), 2);
}
