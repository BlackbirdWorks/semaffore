//! Durations, read as Go's `time.ParseDuration` reads them. The wanted nanoseconds are what that function gave.

use rstest::rstest;
use semaffore_config::{Duration, ScalarError};

const REFUSED: Result<u128, ScalarError> = Err(ScalarError::Duration);

#[rstest]
#[case::small_unit_first("30s1m", Ok(90_000_000_000))]
#[case::a_part_below_a_nanosecond_is_cut("1.0000000019s", Ok(1_000_000_001))]
#[case::the_largest_duration("9223372036854775807ns", Ok(9_223_372_036_854_775_807))]
#[case::one_past_the_largest("9223372036854775808ns", REFUSED)]
#[case::past_the_largest_in_hours("4000000h", REFUSED)]
#[case::seconds("30s", Ok(30_000_000_000))]
#[case::a_fraction_of_a_second(".5s", Ok(500_000_000))]
#[case::a_plus_sign("+2h", Ok(7_200_000_000_000))]
#[case::negative("-1s", REFUSED)]
#[case::zero("0s", REFUSED)]
#[case::no_unit("30", REFUSED)]
#[case::minutes_and_seconds("1m30s", Ok(90_000_000_000))]
#[case::milliseconds("100ms", Ok(100_000_000))]
#[case::empty("", REFUSED)]
#[case::a_space("1 s", REFUSED)]
fn a_duration_reads_as_go_reads_it(#[case] text: &str, #[case] want: Result<u128, ScalarError>) {
    let got = text
        .parse::<Duration>()
        .map(|duration| duration.get().as_nanos());
    assert_eq!(got, want);
}
