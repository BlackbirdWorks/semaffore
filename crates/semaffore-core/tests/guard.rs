//! A background task that goes on after a panic.

use std::any::Any;
use std::cell::Cell;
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

/// Counts its drop and, while links are left, panics in it with the next link as the payload.
struct Chain {
    left: u8,
    drops: Arc<AtomicUsize>,
}

impl Drop for Chain {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        if self.left > 0 {
            std::panic::resume_unwind(Box::new(Self {
                left: self.left.saturating_sub(1),
                drops: Arc::clone(&self.drops),
            }));
        }
    }
}

thread_local! {
    /// The drops of [`Endless`] on the thread of the one row that throws it.
    static ENDLESS_DROPS: Cell<usize> = const { Cell::new(0) };
}

/// A chain without an end. It holds nothing, so the link that is leaked is no allocation; its drops are counted
/// beside it, on the thread of the test.
struct Endless;

impl Drop for Endless {
    fn drop(&mut self) {
        ENDLESS_DROPS.with(|drops| drops.set(drops.get().saturating_add(1)));
        std::panic::resume_unwind(Box::new(Self));
    }
}

#[rstest]
#[case::a_plain_payload(Some(0), 1)]
#[case::a_payload_that_panics_once_as_it_is_dropped(Some(1), 2)]
#[case::a_chain_shorter_than_the_bound(Some(5), 6)]
#[case::a_chain_as_long_as_the_bound(Some(7), 8)]
#[case::a_chain_longer_than_the_bound(None, 8)]
fn discard_panic(#[case] links: Option<u8>, #[case] dropped: usize) {
    let drops = Arc::new(AtomicUsize::new(0));
    let payload: Box<dyn Any + Send> = match links {
        Some(left) => Box::new(Chain {
            left,
            drops: Arc::clone(&drops),
        }),
        None => Box::new(Endless),
    };
    let discarded = catch_unwind(AssertUnwindSafe(|| semaffore_core::discard_panic(payload)));
    // forgotten, not dropped: what got out of a broken `discard_panic` panics once more
    assert!(
        discarded.map_err(std::mem::forget).is_ok(),
        "a panic got out"
    );
    let endless = ENDLESS_DROPS.with(Cell::get);
    assert_eq!(
        drops.load(Ordering::SeqCst).saturating_add(endless),
        dropped
    );
    assert_eq!(
        Arc::strong_count(&drops),
        1,
        "every counted payload is freed"
    );
}
