//! The uses of one flag between two takes.

use rstest::rstest;
use semaffore_claims::UsageSlot;

/// Each row: the uses added as `(by, time)`, the `before` of the take and what it gives.
#[rstest]
#[case::nothing_added(&[], 7, (0, 7))]
#[case::one_use(&[(1, 10)], 7, (1, 10))]
#[case::counts_add_up_and_the_latest_time_wins(&[(1, 20), (2, 10)], 0, (3, 20))]
fn add(#[case] uses: &[(i64, i64)], #[case] before: i64, #[case] want: (i64, i64)) {
    let slot = UsageSlot::default();
    for &(by, now) in uses {
        slot.add(by, now);
    }
    assert_eq!(slot.take(before), want);
}

/// Each row: after a take of one use at time 10, the uses added as `(by, time)`, the `before` of the next take and
/// what it gives.
#[rstest]
#[case::the_count_and_the_time_start_again(&[(1, 3)], 0, (1, 3))]
#[case::the_time_before_is_given_back(&[], 3, (0, 3))]
fn take(#[case] then: &[(i64, i64)], #[case] before: i64, #[case] want: (i64, i64)) {
    let slot = UsageSlot::default();
    slot.add(1, 10);
    assert_eq!(slot.take(0), (1, 10));
    for &(by, now) in then {
        slot.add(by, now);
    }
    assert_eq!(slot.take(before), want);
}
