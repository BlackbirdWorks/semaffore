//! When a client whose calls are not answered is made again.

use std::sync::Arc;
use std::time::Duration;

use arc_swap as _;
use futures_util as _;
use parking_lot as _;
use rstest::rstest;
use semaffore_breaker::Stall;
use tokio as _;

const BOUND: Duration = Duration::from_millis(100);

/// Each call: seconds after the first, milliseconds waited, and whether the server answered instead.
#[rstest]
#[case::three_calls(&[(0, 100, false), (0, 100, false), (1, 100, false)], &[false, false, true])]
#[case::one_long_call(&[(0, 5000, false)], &[true])]
#[case::calls_of_one_short_pause_are_not_a_stall(&[(0, 100, false), (0, 100, false), (0, 100, false)], &[false, false, false])]
#[case::many_calls_within_a_second_are_not_one_either(
    &[(0, 100, false), (0, 100, false), (0, 100, false), (0, 100, false)],
    &[false, false, false, false],
)]
#[case::a_call_dropped_just_under_its_deadline_counts(&[(0, 99, false), (0, 99, false), (1, 99, false)], &[false, false, true])]
#[case::calls_given_up_early_say_nothing(&[(0, 10, false), (0, 10, false), (0, 10, false)], &[false, false, false])]
#[case::an_answer_starts_the_count_again(
    &[(0, 100, false), (0, 100, false), (0, 0, true), (1, 100, false)],
    &[false, false, false, false],
)]
#[case::calls_far_apart_are_not_one_stall(&[(0, 100, false), (1, 100, false), (602, 100, false)], &[false, false, false])]
// semaphore has no such count; the same calls under two threads are the loom model `calls_of_long_ago_count_for_nothing`
#[case::two_calls_after_a_long_quiet_count_afresh(
    &[(0, 100, false), (1, 100, false), (7200, 100, false), (7200, 100, false)],
    &[false, false, false, false],
)]
#[case::a_segment_read_every_few_minutes(&[(0, 100, false), (300, 100, false), (600, 100, false)], &[false, false, true])]
#[case::no_second_client_within_the_pause(&[(0, 5000, false), (9, 5000, false), (10, 100, false)], &[true, false, true])]
fn unanswered(#[case] calls: &[(u64, u64, bool)], #[case] want: &[bool]) {
    let stall = Arc::new(Stall::default());
    let got: Vec<bool> = calls
        .iter()
        .map(|&(at, waited, answered)| {
            let waited = Duration::from_millis(waited);
            if answered {
                stall.answered();
                return false;
            }
            // the claim is dropped at once: the client is made
            Stall::counts(waited, BOUND)
                && stall.unanswered(Duration::from_secs(at), waited).is_some()
        })
        .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::half_the_bound(50, true)]
#[case::just_under_half(49, false)]
fn counts(#[case] waited_ms: u64, #[case] want: bool) {
    assert_eq!(Stall::counts(Duration::from_millis(waited_ms), BOUND), want);
}

#[rstest]
#[case::just_under_the_long_wait(4999, true)]
#[case::the_long_wait(5000, false)]
fn asks_first(#[case] waited_ms: u64, #[case] want: bool) {
    assert_eq!(Stall::asks_first(Duration::from_millis(waited_ms)), want);
}

#[rstest]
fn one_client_is_made_at_a_time() {
    let stall = Arc::new(Stall::default());
    let long = Duration::from_secs(5);
    let later = Duration::from_mins(1);
    let first = stall.unanswered(Duration::ZERO, long);
    let claimed = first.is_some();
    let held = stall.unanswered(later, long).is_some();
    drop(first);
    let after = stall.unanswered(later, long).is_some();
    assert_eq!([claimed, held, after], [true, false, true]);
}

#[rstest]
#[case::past_48_bit_timestamp(
    &[(1_u64 << 48) - 2_000, (1_u64 << 48) + 1_000, (1_u64 << 48) + 1_000],
    &[false, false, true],
)]
fn unanswered_across_48_bit_ms_boundary(#[case] times_ms: &[u64], #[case] want: &[bool]) {
    let stall = Arc::new(Stall::default());
    let got: Vec<bool> = times_ms
        .iter()
        .map(|&at_ms| {
            stall
                .unanswered(Duration::from_millis(at_ms), BOUND)
                .is_some()
        })
        .collect();
    assert_eq!(got, want);
}
