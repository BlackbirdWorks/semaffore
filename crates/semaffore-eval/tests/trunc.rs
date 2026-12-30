//! `trunc_u32` at the edges of its range.

use rstest::rstest;
use semaffore_eval::bucket::trunc_u32;

#[rstest]
#[case::cut_towards_zero(1.9, 1)]
#[case::negative_fraction(-0.5, 0)]
#[case::negative(-2.0, 0)]
#[case::highest_fraction(4_294_967_295.9, u32::MAX)]
#[case::past_the_highest(4_294_967_296.0, u32::MAX)]
#[case::infinite(f64::INFINITY, u32::MAX)]
#[case::negative_infinite(f64::NEG_INFINITY, 0)]
#[case::not_a_number(f64::NAN, 0)]
fn trunc_u32_saturates(#[case] value: f64, #[case] want: u32) {
    assert_eq!(trunc_u32(value), want);
}
