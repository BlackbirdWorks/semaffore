//! A background task that goes on after a panic.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{BoxFuture, Waiter};
use semaffore_testhelpers::capture_logs;

const TASK: &str = "counting";

/// What a round does.
#[derive(Clone, Copy)]
enum Round {
    Ends,
    Panics,
    /// Panics with a payload whose `Drop` panics too.
    PanicsWithABomb,
}

struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new("the payload fails as it is dropped"));
    }
}

fn value(round: Round) -> u8 {
    match round {
        Round::Ends => 7,
        Round::Panics => std::panic::resume_unwind(Box::new("the round fails")),
        Round::PanicsWithABomb => std::panic::resume_unwind(Box::new(Bomb)),
    }
}

#[rstest]
#[case::a_round_that_ends(Round::Ends, Some(7), 0)]
#[case::a_round_that_panics(Round::Panics, None, 1)]
#[case::a_payload_that_panics_as_it_is_dropped(Round::PanicsWithABomb, None, 1)]
#[tokio::test]
async fn guarded(#[case] round: Round, #[case] want: Option<u8>, #[case] lines: usize) {
    let logs = capture_logs();
    assert_eq!(
        semaffore_core::guarded(TASK, async { value(round) }).await,
        want
    );
    assert_eq!(logs.lines_with(TASK), lines);
}

#[rstest]
#[case::a_round_that_ends(Round::Ends, Some(7), 0)]
#[case::a_round_that_panics(Round::Panics, None, 1)]
#[case::a_payload_that_panics_as_it_is_dropped(Round::PanicsWithABomb, None, 1)]
fn guarded_call(#[case] round: Round, #[case] want: Option<u8>, #[case] lines: usize) {
    let logs = capture_logs();
    assert_eq!(semaffore_core::guarded_call(TASK, || value(round)), want);
    assert_eq!(logs.lines_with(TASK), lines);
}

/// A waiter that counts what it is asked and then ends or panics.
struct Asked {
    panics: bool,
    asked: AtomicUsize,
}

impl Waiter for Asked {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let panics = self.panics;
        Box::pin(async move { assert!(!panics, "the waiter fails") })
    }
}

#[rstest]
#[case::the_waiter_waits(false, 0)]
#[case::a_waiter_that_panics_gives_way_to_the_timer(true, 1)]
#[tokio::test(start_paused = true)]
async fn pause(#[case] panics: bool, #[case] lines: usize) {
    let logs = capture_logs();
    let waiter = Arc::new(Asked {
        panics,
        asked: AtomicUsize::new(0),
    });
    let interval = Duration::from_secs(1);
    let before = tokio::time::Instant::now();
    semaffore_core::pause(TASK, waiter.as_ref(), interval).await;
    assert_eq!(
        before.elapsed() >= interval,
        panics,
        "the timer is used exactly when the waiter fails"
    );
    assert_eq!(waiter.asked.load(Ordering::SeqCst), 1);
    assert_eq!(logs.lines_with(TASK), lines);
}

/// Panics as it is dropped with a payload that panics as it is dropped too.
struct DoubleBomb;

impl Drop for DoubleBomb {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new(Bomb));
    }
}

#[rstest]
#[case::a_plain_payload(|held: Arc<()>| -> Box<dyn Any + Send> { Box::new(held) })]
#[case::a_payload_that_panics_as_it_is_dropped(|held: Arc<()>| -> Box<dyn Any + Send> {
    Box::new((held, Bomb))
})]
#[case::a_drop_that_throws_a_payload_that_panics_as_it_is_dropped(
    |held: Arc<()>| -> Box<dyn Any + Send> { Box::new((held, DoubleBomb)) }
)]
fn discard_panic(#[case] payload: fn(Arc<()>) -> Box<dyn Any + Send>) {
    let held = Arc::new(());
    let payload = payload(Arc::clone(&held));
    let discarded = catch_unwind(AssertUnwindSafe(|| semaffore_core::discard_panic(payload)));
    // forgotten, not dropped: what got out of a broken `discard_panic` panics once more
    assert!(
        discarded.map_err(std::mem::forget).is_ok(),
        "a panic got out"
    );
    assert_eq!(Arc::strong_count(&held), 1, "the payload is dropped");
}
