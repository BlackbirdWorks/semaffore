//! The numeric conversions at the edges of their ranges.

use rstest::rstest;
use std::cmp::Ordering;

use semaffore_rules::num;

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
fn int_to_float(#[case] value: i64, #[case] want: f64) {
    assert_eq!(num::int_to_float(value).to_bits(), want.to_bits());
}

#[rstest]
#[case::cut_towards_zero(-1.9, Some(-1))]
#[case::lowest(-TWO_63, Some(i64::MIN))]
#[case::past_the_highest(TWO_63, None)]
#[case::not_a_number(f64::NAN, None)]
#[case::infinite(f64::NEG_INFINITY, None)]
fn float_to_int(#[case] value: f64, #[case] want: Option<i64>) {
    assert_eq!(num::float_to_int(value), want);
}

#[rstest]
#[case::equal(5.0, 5, Some(Ordering::Equal))]
#[case::above(5.5, 5, Some(Ordering::Greater))]
#[case::below(-0.5, 0, Some(Ordering::Less))]
#[case::past_the_integers(1e30, i64::MAX, Some(Ordering::Greater))]
#[case::not_a_number(f64::NAN, 0, None)]
fn cmp_float_int(#[case] float: f64, #[case] int: i64, #[case] want: Option<Ordering>) {
    assert_eq!(num::cmp_float_int(float, int), want);
}

#[rstest]
#[case::whole(3.0, true)]
#[case::negative_whole(-3.0, true)]
#[case::with_a_fraction(3.5, false)]
fn is_integral(#[case] value: f64, #[case] want: bool) {
    assert_eq!(num::is_integral(value), want);
}

#[rstest]
#[case::decimal("1.5", Some(1.5))]
#[case::hexadecimal("0x1p3", Some(8.0))]
#[case::uppercase_hex("0X1P3", Some(8.0))]
#[case::underscores("1_000", Some(1000.0))]
#[case::infinity("Infinity", Some(f64::INFINITY))]
#[case::zero("0", Some(0.0))]
#[case::negative_zero("-0.0", Some(-0.0))]
#[case::hex_zero("0x0p0", Some(0.0))]
#[case::hex_min_subnormal("0x1p-1074", Some(f64::from_bits(1)))]
#[case::decimal_underflow("1e-400", Some(0.0))]
#[case::hex_underflow("0x1p-2000", Some(0.0))]
#[case::out_of_range("1e999", None)]
#[case::not_a_number_text("one", None)]
#[case::empty("", None)]
fn go_parse_float(#[case] text: &str, #[case] want: Option<f64>) {
    assert_eq!(
        num::go_parse_float(text).map(f64::to_bits),
        want.map(f64::to_bits)
    );
}
