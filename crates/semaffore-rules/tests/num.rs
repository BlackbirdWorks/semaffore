//! The numeric conversions at the edges of their ranges.

use rstest::rstest;
use semaffore_rules::num::{float_to_int, int_to_float};

const TWO_63: f64 = 9_223_372_036_854_775_808.0;

#[rstest]
#[case::zero(0, 0.0)]
#[case::minus_one(-1, -1.0)]
#[case::low_half_full(0xFFFF_FFFF, 4_294_967_295.0)]
#[case::below_minus_low_half(-0x1_0000_0001, -4_294_967_297.0)]
#[case::tie_to_even_down((1 << 53) + 1, 9_007_199_254_740_992.0)]
#[case::tie_to_even_up((1 << 53) + 3, 9_007_199_254_740_996.0)]
#[case::negative_tie(-(1 << 53) - 1, -9_007_199_254_740_992.0)]
#[case::just_above_a_tie((1 << 62) + 513, 4_611_686_018_427_388_928.0)]
#[case::max(i64::MAX, TWO_63)]
#[case::min(i64::MIN, -TWO_63)]
fn int_to_float_rounds_to_nearest_even(#[case] value: i64, #[case] want: f64) {
    assert_eq!(int_to_float(value).to_bits(), want.to_bits());
}

#[rstest]
#[case::cut_towards_zero(-1.9, Some(-1))]
#[case::lowest(-TWO_63, Some(i64::MIN))]
#[case::past_the_highest(TWO_63, None)]
#[case::not_a_number(f64::NAN, None)]
#[case::infinite(f64::NEG_INFINITY, None)]
fn float_to_int_refuses_what_does_not_fit(#[case] value: f64, #[case] want: Option<i64>) {
    assert_eq!(float_to_int(value), want);
}
