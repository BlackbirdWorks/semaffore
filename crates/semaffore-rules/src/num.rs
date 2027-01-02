//! The few numeric conversions of the evaluator, each behind one named function.

use std::cmp::Ordering;

use num_traits::ToPrimitive;

/// An integer as a float (Go `float64(int)`).
#[must_use]
pub fn int_to_float(value: i64) -> f64 {
    // both halves and the high one's scale are exact, so the sum rounds once, to nearest even, like Go
    let [h0, h1, h2, h3, l0, l1, l2, l3] = value.to_be_bytes();
    let high = f64::from(i32::from_be_bytes([h0, h1, h2, h3])) * 4_294_967_296.0;
    let low = f64::from(u32::from_be_bytes([l0, l1, l2, l3]));
    high + low
}

/// A float cut to an integer (Go `int(float64)`), `None` when it is not finite or out of range.
#[must_use]
pub fn float_to_int(value: f64) -> Option<i64> {
    value.to_i64()
}

/// A float against an integer by exact value (semaphore's `cmpFloatInt64`), `None` for NaN.
///
/// Neither side is converted to the type of the other: a fraction, a value beyond the range of `i64` and an integer
/// above 2^53 all keep their place.
///
/// ```
/// use std::cmp::Ordering;
///
/// use semaffore_rules::num::cmp_float_int;
///
/// assert_eq!(cmp_float_int(5.5, 5), Some(Ordering::Greater));
/// assert_eq!(cmp_float_int(1e30, i64::MAX), Some(Ordering::Greater));
/// ```
#[must_use]
pub fn cmp_float_int(float: f64, int: i64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    // out of range only here: below -2^63 or from 2^63 up
    let Some(whole) = float_to_int(float) else {
        return float.partial_cmp(&0.0);
    };
    Some(whole.cmp(&int).then(float.partial_cmp(&float.trunc())?))
}

/// True when the float has no fractional part.
#[must_use]
pub fn is_integral(value: f64) -> bool {
    value.is_finite() && value.trunc().total_cmp(&value).is_eq()
}

/// Go's `strconv.ParseFloat(text, 64)`.
///
/// `None` is a syntax error, or a value out of range: Go returns such a value with `ErrRange`, which the query library
/// reads as not a number. Beside decimal numbers Go reads hexadecimal floats (`0x1p3`), `inf`, `infinity` and `nan` in
/// any case, and underscores between digits (`1_000`).
///
/// ```
/// use semaffore_rules::num::go_parse_float;
///
/// assert_eq!(go_parse_float("0x1p3"), Some(8.0));
/// assert_eq!(go_parse_float("1e999"), None);
/// assert_eq!(go_parse_float("inf"), Some(f64::INFINITY));
/// ```
#[must_use]
pub fn go_parse_float(text: &str) -> Option<f64> {
    if text.contains('_') {
        if !underscores_ok(text) {
            return None;
        }
        let stripped: String = text.chars().filter(|c| *c != '_').collect();
        return parse_without_underscores(&stripped);
    }
    parse_without_underscores(text)
}

fn parse_without_underscores(text: &str) -> Option<f64> {
    let (negative, body) = match text.as_bytes().first() {
        Some(b'-') => (true, text.get(1..)?),
        Some(b'+') => (false, text.get(1..)?),
        _ => (false, text),
    };
    let lower = body.to_ascii_lowercase();
    if let Some(hex) = lower.strip_prefix("0x") {
        let value = parse_hex(hex).filter(|value| value.is_finite())?;
        return Some(if negative { -value } else { value });
    }
    // Rust and Go share the decimal grammar and the special words, except `+nan` and `-nan`, which only Rust reads
    if body.eq_ignore_ascii_case("nan") && text.len() != body.len() {
        return None;
    }
    // the sign is part of the text for Rust; a second sign is not valid in either
    if body.starts_with(['+', '-']) {
        return None;
    }
    // Go reads a value out of range with an error that the library's `ToNumber` does not recognise: not a number
    let value = text.parse::<f64>().ok()?;
    let word = body
        .get(..1)
        .is_some_and(|first| first.eq_ignore_ascii_case("i"));
    (value.is_finite() || word || value.is_nan()).then_some(value)
}

/// Go's `underscoreOK`: underscores only between digits or between a base prefix and a digit.
fn underscores_ok(text: &str) -> bool {
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let bytes = body.as_bytes();
    let mut saw = b'^';
    let mut hex = false;
    let mut start = 0;
    if let (Some(b'0'), Some(second)) = (bytes.first(), bytes.get(1)) {
        let second = second.to_ascii_lowercase();
        if matches!(second, b'b' | b'o' | b'x') {
            start = 2;
            saw = b'0';
            hex = second == b'x';
        }
    }
    for byte in bytes.iter().skip(start) {
        let lower = byte.to_ascii_lowercase();
        if byte.is_ascii_digit() || (hex && matches!(lower, b'a'..=b'f')) {
            saw = b'0';
        } else if *byte == b'_' {
            if saw != b'0' {
                return false;
            }
            saw = b'_';
        } else if saw == b'_' {
            return false;
        } else {
            saw = b'!';
        }
    }
    saw != b'_'
}

/// The text after `0x`: hexadecimal digits with one optional point and a mandatory binary exponent.
fn parse_hex(text: &str) -> Option<f64> {
    let (mantissa, exponent) = text.split_once('p')?;
    let exponent = binary_exponent(exponent)?;
    let (value, shift) = hex_mantissa(mantissa)?;
    if value == 0 {
        return Some(0.0);
    }
    Some(scale(value, exponent.checked_add(shift)?))
}

/// The bits of a hexadecimal mantissa as they are read.
#[derive(Default)]
struct Mantissa {
    value: u128,
    /// A digit that did not fit was not zero.
    sticky: bool,
    /// The power of two the value is off by.
    shift: i64,
}

impl Mantissa {
    fn push(&mut self, digit: u128, after_point: bool) -> Option<()> {
        if self.value >> 120 == 0 {
            self.value = (self.value << 4) | digit;
            if after_point {
                self.shift = self.shift.checked_sub(4)?;
            }
        } else {
            // more digits than fit: only whether any is non-zero still matters
            self.sticky |= digit != 0;
            if !after_point {
                self.shift = self.shift.checked_add(4)?;
            }
        }
        Some(())
    }
}

/// The value and the binary shift of hexadecimal digits with at most one point.
fn hex_mantissa(text: &str) -> Option<(u128, i64)> {
    let mut mantissa = Mantissa::default();
    let mut seen_point = false;
    let mut digits = 0_usize;
    for c in text.chars() {
        if c == '.' {
            if seen_point {
                return None;
            }
            seen_point = true;
            continue;
        }
        let digit = u128::from(c.to_digit(16)?);
        digits = digits.saturating_add(1);
        mantissa.push(digit, seen_point)?;
    }
    if digits == 0 {
        return None;
    }
    let value = mantissa.value | u128::from(mantissa.sticky);
    Some((value, mantissa.shift))
}

/// The signed decimal exponent after `p`.
fn binary_exponent(text: &str) -> Option<i64> {
    let (sign, digits) = match text.as_bytes().first() {
        Some(b'-') => (-1_i64, text.get(1..)?),
        Some(b'+') => (1, text.get(1..)?),
        _ => (1, text),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // an exponent beyond any range saturates: the result is then zero or infinite
    let magnitude = digits.parse::<i64>().unwrap_or(1 << 40).min(1 << 40);
    magnitude.checked_mul(sign)
}

/// `value * 2^exponent`, rounded once to the nearest even float.
fn scale(value: u128, exponent: i64) -> f64 {
    let bits = i64::from(128_u32.saturating_sub(value.leading_zeros()));
    // the smallest exponent of a 53 bit mantissa is -1074
    let drop = bits
        .saturating_sub(53)
        .max((-1074_i64).saturating_sub(exponent))
        .max(0);
    let dropped = u32::try_from(drop).unwrap_or(u32::MAX);
    let mut kept = value.checked_shr(dropped).unwrap_or(0);
    if dropped > 0 {
        let rest = if dropped >= 128 {
            value
        } else {
            value & 1_u128.wrapping_shl(dropped).wrapping_sub(1)
        };
        let half = 1_u128.checked_shl(dropped.saturating_sub(1)).unwrap_or(0);
        if dropped > 128 {
            kept = 0;
        } else if rest > half || (rest == half && kept & 1 == 1) {
            kept = kept.saturating_add(1);
        }
    }
    let hi = u32::try_from(kept >> 32).unwrap_or(u32::MAX);
    let lo = u32::try_from(kept & 0xffff_ffff).unwrap_or(0);
    let mut result = f64::from(hi).mul_add(4_294_967_296.0, f64::from(lo));
    let mut remaining = exponent.saturating_add(drop);
    while remaining != 0 && result != 0.0 && result.is_finite() {
        let step = remaining.clamp(-500, 500);
        // 2^step from its bits: exact, where the precision of `powi` is not specified (Miri varies it)
        let biased = u64::try_from(step.saturating_add(1023)).unwrap_or(0);
        result *= f64::from_bits(biased.wrapping_shl(52));
        remaining = remaining.saturating_sub(step);
    }
    result
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every `i64`, `int_to_float` is finite and never panics; for `|v| <= 2^53`, it round-trips through `float_to_int` unchanged.
    #[kani::proof]
    fn int_to_float_finite_and_exact() {
        let value: i64 = kani::any();
        let float = int_to_float(value);
        assert!(float.is_finite());
        let limit = 1_i64 << 53;
        if value >= -limit && value <= limit {
            assert!(float_to_int(float) == Some(value));
        }
    }

    /// For every `f64` and `i64`, `cmp_float_int` never panics, returns `None` iff `f` is NaN, and matches `k.cmp(&i)` when `f` is an exact integer float in range.
    #[kani::proof]
    fn cmp_float_int_total_and_consistent() {
        let float: f64 = kani::any();
        let int: i64 = kani::any();
        let got = cmp_float_int(float, int);
        assert!(got.is_none() == float.is_nan());
        if float.is_finite()
            && let Some(whole) = float_to_int(float)
            && int_to_float(whole) == float
        {
            assert!(got == Some(whole.cmp(&int)));
        }
    }

    /// For every `u128` and bounded exponent in `-2000..=2000`, `scale` never panics or shifts out of range.
    #[kani::proof]
    #[kani::unwind(6)]
    fn scale_never_panics() {
        let value: u128 = kani::any();
        let exponent: i64 = kani::any();
        kani::assume((-2000..=2000).contains(&exponent));
        let out = scale(value, exponent);
        assert!(!out.is_nan());
    }
}
