//! Durations, read as Go's `time.ParseDuration` reads them. The wanted nanoseconds are what that function gave.

use rstest::rstest;
use semaffore_config::{ByteSize, DelayOrZero, Duration, ScalarError};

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
fn duration_get(#[case] text: &str, #[case] want: Result<u128, ScalarError>) {
    let got = text
        .parse::<Duration>()
        .map(|duration| duration.get().as_nanos());
    assert_eq!(got, want);
}

/// The nanoseconds of a length that is held, and the text Go prints for it.
#[rstest]
#[case::a_second(1_000_000_000, Some("1s"))]
#[case::nanoseconds(999, Some("999ns"))]
#[case::a_part_of_a_millisecond(1_500_000, Some("1.5ms"))]
#[case::hours(3_600_000_000_000, Some("1h0m0s"))]
#[case::the_longest_of_go(9_223_372_036_854_775_807, Some("2562047h47m16.854775807s"))]
#[case::one_past_the_longest(9_223_372_036_854_775_808, None)]
#[case::zero(0, None)]
fn duration_of(#[case] nanos: u64, #[case] want: Option<&str>) {
    let got = Duration::of(std::time::Duration::from_nanos(nanos));
    assert_eq!(got.map(|held| held.to_string()).as_deref(), want);
}

#[rstest]
#[case::zero("0", Ok(0))]
#[case::zero_with_a_unit("0s", Ok(0))]
#[case::minutes("2m", Ok(120_000_000_000))]
#[case::negative("-1s", REFUSED)]
#[case::no_unit("30", REFUSED)]
#[case::empty("", REFUSED)]
fn delay_or_zero_get(#[case] text: &str, #[case] want: Result<u128, ScalarError>) {
    let got = text
        .parse::<DelayOrZero>()
        .map(|delay| delay.get().as_nanos());
    assert_eq!(got, want);
}

const NO_SIZE: Result<u64, ScalarError> = Err(ScalarError::ByteSize);

#[rstest]
#[case::a_number("4096", Ok(4096))]
#[case::zero("0", Ok(0))]
#[case::decimal_unit("2k", Ok(2000))]
#[case::binary_unit("1 MiB", Ok(1_048_576))]
#[case::a_fraction("1.5k", Ok(1500))]
#[case::the_largest_unit("1t", Ok(1_000_000_000_000))]
#[case::no_digits("k", NO_SIZE)]
#[case::a_unit_past_the_largest("1p", NO_SIZE)]
#[case::negative("-1", NO_SIZE)]
#[case::empty("", NO_SIZE)]
fn byte_size_bytes(#[case] text: &str, #[case] want: Result<u64, ScalarError>) {
    assert_eq!(text.parse::<ByteSize>().map(ByteSize::bytes), want);
}

// a length outside a Go duration could not be read back from what it is written as
#[rstest]
#[case::zero(0, false)]
#[case::one_nanosecond(1, true)]
#[case::the_longest(i64::MAX.unsigned_abs(), true)]
#[case::one_past_the_longest(i64::MAX.unsigned_abs().saturating_add(1), false)]
fn duration_of_a_length_that_no_duration_string_holds_is_refused(
    #[case] nanos: u64,
    #[case] held: bool,
) {
    let made = Duration::of(std::time::Duration::from_nanos(nanos));
    assert_eq!(made.is_some(), held);
}
