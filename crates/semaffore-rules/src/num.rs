//! The few numeric conversions of the evaluator, each behind one named function.

/// An integer as a float (Go `float64(int)`).
#[must_use]
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "Go converts int to float64 the same way in toFloat"
)]
pub const fn int_to_float(value: i64) -> f64 {
    value as f64
}

/// A float cut to an integer (Go `int(float64)`), `None` when it is not finite or out of range.
#[must_use]
#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "Go converts float64 to int by truncation in toInt; the range is checked first"
)]
pub fn float_to_int(value: f64) -> Option<i64> {
    // 2^63 as a float; the upper bound is exclusive
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if value.is_finite() && (-LIMIT..LIMIT).contains(&value) {
        Some(value.trunc() as i64)
    } else {
        None
    }
}

/// True when the float has no fractional part.
#[must_use]
pub fn is_integral(value: f64) -> bool {
    value.is_finite() && value.trunc().total_cmp(&value).is_eq()
}
