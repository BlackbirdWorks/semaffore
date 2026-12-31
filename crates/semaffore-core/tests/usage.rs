//! The counters of the flags: [`SetCounters`] and [`UsageSlot`].

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{SetCounters, UsageSlot};

/// The time of the counts.
const NOW: i64 = 1_700_000_000;

/// The counters of one flag, `a`, with its slot.
fn counters() -> (SetCounters, Arc<UsageSlot>) {
    let slot = Arc::new(UsageSlot::default());
    let counters = SetCounters::new("default", ["a"].into_iter(), |_| Arc::clone(&slot));
    (counters, slot)
}

#[rstest]
#[case::nothing_counted_keeps_the_time_before(&[], 7, (0, 7))]
#[case::a_count_gives_its_time(&[NOW], 0, (1, NOW))]
#[case::the_latest_time_of_the_counts(&[NOW + 1, NOW], 0, (2, NOW + 1))]
fn take(#[case] counted: &[i64], #[case] before: i64, #[case] want: (i64, i64)) {
    let (counters, slot) = counters();
    for &at in counted {
        counters.count("a", at);
    }
    assert_eq!(slot.take(before), want);
    assert_eq!(slot.take(want.1), (0, want.1), "the count starts again");
}

#[rstest]
#[case::no_whole_answer_adds_nothing(&[], (0, 0))]
#[case::a_whole_answer_is_a_use_of_each_flag(&[NOW], (1, NOW))]
#[case::the_whole_answers_are_added_together(&[NOW, NOW + 1], (2, NOW + 1))]
fn fold(#[case] answers: &[i64], #[case] want: (i64, i64)) {
    let (counters, slot) = counters();
    for &at in answers {
        counters.count_all(at);
    }
    counters.fold();
    assert_eq!(slot.take(0), want);
    counters.fold();
    assert_eq!(slot.take(0), (0, 0), "a fold takes them once");
}
