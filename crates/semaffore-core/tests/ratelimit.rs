//! The request limit of a connection. `Elapsed` is a clock the caller implements and has no table of its own.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Elapsed, Limit, Limited, Monotonic, Object, ObjectInfo, Source, SourceError,
};

/// A clock that the test moves, in milliseconds.
#[derive(Default)]
struct Hand(AtomicU64);

impl Elapsed for Hand {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

struct Nothing;

impl Source for Nothing {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }
}

/// A limit on a hand clock that starts at one second.
fn limit(per_second: u32) -> (Arc<Limit>, Arc<Hand>) {
    let clock = Arc::new(Hand(AtomicU64::new(1000)));
    let port: Arc<dyn Elapsed> = Arc::<Hand>::clone(&clock);
    (Arc::new(Limit::new(per_second, port)), clock)
}

/// How many of `asked` takes are taken.
fn taken(limit: &Limit, asked: usize) -> usize {
    std::iter::repeat_with(|| limit.take())
        .take(asked)
        .flatten()
        .count()
}

#[rstest]
#[case::a_real_clock_starts_at_nothing(Duration::ZERO)]
#[case::and_reads_the_tokio_clock(Duration::from_secs(3))]
#[tokio::test(start_paused = true)]
async fn start(#[case] advanced: Duration) {
    let clock = Monotonic::start();
    tokio::time::advance(advanced).await;
    assert_eq!(clock.elapsed(), advanced);
}

#[rstest]
#[case::a_burst_of_one_second(3, 3)]
#[case::of_one(1, 1)]
#[case::of_zero(0, 0)]
fn new(#[case] per_second: u32, #[case] burst: usize) {
    assert_eq!(taken(&limit(per_second).0, 5), burst);
}

#[rstest]
#[case::small(1)]
#[case::large(500)]
fn per_second(#[case] rate: u32) {
    assert_eq!(limit(rate).0.per_second(), rate);
}

#[rstest]
#[case::none_within_the_burst(2, 0)]
#[case::those_over_it(5, 3)]
fn refused(#[case] asked: usize, #[case] want: u64) {
    let (limit, _) = limit(2);
    taken(&limit, asked);
    assert_eq!(limit.refused(), want);
}

#[rstest]
#[case::no_time_no_token(1000, 0)]
#[case::half_a_second(1500, 1)]
#[case::never_more_than_a_second_worth(9000, 2)]
#[case::a_clock_that_steps_back(0, 0)]
fn take(#[case] then: u64, #[case] want: usize) {
    let (limit, clock) = limit(2);
    assert_eq!(taken(&limit, 2), 2);
    clock.0.store(then, Ordering::SeqCst);
    assert_eq!(taken(&limit, 5), want);
    assert_eq!(limit.take(), Err(SourceError::Throttled));
}

#[rstest]
#[case::the_first_is_made(1, Ok(Vec::new()))]
#[case::the_next_is_not(0, Err(SourceError::Throttled))]
#[tokio::test]
async fn behind(#[case] left: u32, #[case] want: Result<Vec<ObjectInfo>, SourceError>) {
    let source = Limited::behind(Nothing, limit(left).0);
    assert_eq!(source.list("").await, want);
    assert_eq!(source.request_limit(), Some(left));
}

#[rstest]
#[case::none(1, 0)]
#[case::two(3, 2)]
#[tokio::test]
async fn limited_refused(#[case] reads: usize, #[case] want: u64) {
    let (limit, _) = limit(1);
    let source = Limited::behind(Nothing, Arc::clone(&limit));
    for _ in 0..reads {
        let _ = source.read("a").await;
    }
    assert_eq!(limit.refused(), want);
}
