//! The usage sink double: one table for each public function.

use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{AttemptId, Settlement, UsageError, UsageRecord, UsageSink};
use semaffore_testhelpers::{MemoryUsageSink, within_test_timeout};

fn record(flag_set: &str) -> UsageRecord {
    UsageRecord {
        flag_set: flag_set.to_owned(),
        flag: "f".to_owned(),
        count: 1,
        last_used: 100,
    }
}

async fn answer(sink: &MemoryUsageSink, flag_set: &str, index: usize) -> Option<UsageError> {
    sink.export(&[record(flag_set)], index).await.err()
}

#[rstest]
#[tokio::test]
async fn new() {
    let sink = MemoryUsageSink::new();
    assert_eq!(answer(&sink, "s", 0).await, None);
    assert_eq!(
        (sink.kind(), sink.open_attempts(), sink.settled()),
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
    let sink = MemoryUsageSink::new();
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
    let sink = MemoryUsageSink::new();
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
    let sink = MemoryUsageSink::new();
    sink.fail_set("a", UsageError::Refused);
    assert_eq!(answer(&sink, flag_set, 0).await, want);
}

#[rstest]
#[tokio::test]
async fn recover() {
    let sink = MemoryUsageSink::new();
    sink.script([Err(UsageError::Unavailable)]);
    sink.fail(UsageError::Refused);
    sink.fail_set("s", UsageError::ReadOnly);
    sink.panic_next(1);
    sink.recover();
    assert_eq!(answer(&sink, "s", 0).await, None);
}

#[rstest]
#[case::let_go_one_by_one(false)]
#[case::let_go_at_once(true)]
#[tokio::test]
async fn hold(#[case] all: bool) {
    let sink = MemoryUsageSink::new();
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
    let sink = MemoryUsageSink::new();
    if let Some(time) = time {
        sink.takes(time);
    }
    let started = tokio::time::Instant::now();
    assert_eq!(answer(&sink, "s", 0).await, None);
    assert_eq!(started.elapsed(), want);
}

#[rstest]
#[case::a_released_export_still_takes_its_time(Duration::from_secs(8))]
#[tokio::test(start_paused = true)]
async fn hold_then_takes(#[case] want: Duration) {
    let sink = MemoryUsageSink::new();
    sink.takes(want);
    sink.hold().release_all();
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
    let sink = MemoryUsageSink::new();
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
    assert_eq!((sink.open_attempts(), sink.settled()), (open, 1));
    sink.abandon(AttemptId(7));
    assert_eq!(sink.open_attempts(), 0);
}

#[rstest]
#[case::none(0, [false, false, false])]
#[case::one(1, [true, false, false])]
#[case::every(u32::MAX, [true, true, true])]
#[tokio::test]
async fn panic_next(#[case] count: u32, #[case] want: [bool; 3]) {
    let sink = Arc::new(MemoryUsageSink::new());
    sink.panic_next(count);
    let mut got = [false; 3];
    for panicked in &mut got {
        let sink = Arc::clone(&sink);
        let export = tokio::spawn(async move { answer(&sink, "s", 0).await });
        *panicked = export.await.is_err_and(|error| error.is_panic());
    }
    assert_eq!(got, want);
    let kept = want.iter().filter(|panicked| !**panicked).count();
    assert_eq!((sink.written().len(), sink.chunks().len()), (kept, 3));
}

#[rstest]
#[tokio::test]
async fn written() {
    let sink = MemoryUsageSink::new();
    sink.fail_set("b", UsageError::Unavailable);
    for set in ["a", "b", "c"] {
        answer(&sink, set, 0).await;
    }
    assert_eq!(sink.written(), [record("a"), record("c")]);
}

#[rstest]
#[tokio::test]
async fn chunks() {
    let sink = MemoryUsageSink::new();
    sink.fail_next(1, UsageError::Unavailable);
    answer(&sink, "a", 0).await;
    answer(&sink, "a", 1).await;
    assert!(sink.export(&[], 2).await.is_ok());
    let want = [("a", 0), ("a", 1), ("", 2)].map(|(set, index)| (set.to_owned(), index));
    assert_eq!(sink.chunks(), want);
}

#[rstest]
#[case::in_order_then_ok(None, [Some(UsageError::ReadOnly), None, Some(UsageError::Refused), None])]
#[case::before_a_fault(
    Some(UsageError::Unavailable),
    [Some(UsageError::ReadOnly), None, Some(UsageError::Refused), Some(UsageError::Unavailable)]
)]
#[tokio::test]
async fn script(#[case] fault: Option<UsageError>, #[case] want: [Option<UsageError>; 4]) {
    let sink = MemoryUsageSink::new();
    if let Some(fault) = fault {
        sink.fail(fault);
    }
    sink.script([Err(UsageError::ReadOnly), Ok(()), Err(UsageError::Refused)]);
    let mut got = [None; 4];
    for failed in &mut got {
        *failed = answer(&sink, "s", 0).await;
    }
    assert_eq!(got, want);
}

#[rstest]
#[case::not_applied(false, 0)]
#[case::applied(true, 1)]
#[tokio::test]
async fn apply_when_lost(#[case] apply: bool, #[case] want: usize) {
    let sink = MemoryUsageSink::new();
    if apply {
        sink.apply_when_lost();
    }
    sink.fail(UsageError::Lost(AttemptId(1)));
    assert_eq!(
        answer(&sink, "s", 0).await,
        Some(UsageError::Lost(AttemptId(1)))
    );
    assert_eq!(sink.batches().len(), want);
}

#[rstest]
#[case::the_queue_then_the_default(None, [Settlement::Applied, Settlement::NotApplied])]
#[case::the_queue_then_the_standing_answer(
    Some(Settlement::Expired),
    [Settlement::Applied, Settlement::Expired]
)]
#[tokio::test]
async fn settlements(#[case] standing: Option<Settlement>, #[case] want: [Settlement; 2]) {
    let sink = MemoryUsageSink::new();
    if let Some(standing) = standing {
        sink.settles(standing);
    }
    sink.settlements([Settlement::Applied]);
    let got = [
        sink.settle(AttemptId(1)).await,
        sink.settle(AttemptId(1)).await,
    ];
    assert_eq!(got, want);
}

#[rstest]
#[tokio::test]
async fn batches() {
    let sink = MemoryUsageSink::new();
    sink.fail_set("b", UsageError::Refused);
    for set in ["a", "b", "c"] {
        answer(&sink, set, 0).await;
    }
    assert_eq!(sink.batches(), [[record("a")], [record("c")]]);
}

#[rstest]
#[tokio::test]
async fn totals() {
    let sink = MemoryUsageSink::new();
    for set in ["a", "b", "a"] {
        answer(&sink, set, 0).await;
    }
    let want = [("a", 2), ("b", 1)].map(|(set, sum)| ((set.to_owned(), "f".to_owned()), sum));
    assert_eq!(sink.totals(), want.into());
}

#[rstest]
#[tokio::test]
async fn settled() {
    let sink = MemoryUsageSink::new();
    sink.settle(AttemptId(1)).await;
    sink.settle(AttemptId(1)).await;
    assert_eq!(sink.settled(), 2);
}

#[rstest]
#[tokio::test]
async fn abandoned() {
    let sink = MemoryUsageSink::new();
    sink.abandon(AttemptId(1));
    sink.abandon(AttemptId(1));
    assert_eq!(sink.abandoned(), 2);
}

/// Every lost export has an attempt of its own, so closing one leaves the other open.
#[rstest]
#[case::two_flag_sets_lost(["a", "b"], [1, 2])]
#[case::one_flag_set_lost_twice(["a", "a"], [1, 2])]
#[tokio::test]
async fn lost_attempts(#[case] sets: [&str; 2], #[case] want: [u64; 2]) {
    let sink = MemoryUsageSink::new();
    sink.fail(UsageError::Lost(AttemptId(1)));
    let got = [
        answer(&sink, sets[0], 0).await,
        answer(&sink, sets[1], 0).await,
    ];
    assert_eq!(got, want.map(|id| Some(UsageError::Lost(AttemptId(id)))));
    assert_eq!(sink.open_attempts(), 2);
    sink.settle(AttemptId(want[0])).await;
    assert_eq!(sink.open_attempts(), 1);
    sink.abandon(AttemptId(want[1]));
    assert_eq!(sink.open_attempts(), 0);
}

#[rstest]
#[case::eight_threads(8, 200, (1600, 1500, 100, 1600))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counts_are_exact_across_threads(
    #[case] tasks: usize,
    #[case] each: usize,
    #[case] want: (usize, usize, usize, u64),
) {
    let sink = Arc::new(MemoryUsageSink::new());
    sink.fail_next(100, UsageError::Lost(AttemptId(1)));
    let running: Vec<_> = (0..tasks)
        .map(|_| {
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                for index in 0..each {
                    answer(&sink, "s", index).await;
                    sink.settle(AttemptId(0)).await;
                }
            })
        })
        .collect();
    for task in running {
        within_test_timeout("a task", task).await.unwrap().unwrap();
    }
    let got = (
        sink.chunks().len(),
        sink.batches().len(),
        sink.open_attempts(),
        sink.settled(),
    );
    assert_eq!(got, want);
}
