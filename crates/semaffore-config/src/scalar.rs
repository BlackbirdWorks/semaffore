//! Scalar types of the documents: durations, byte sizes and UTC times.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

/// Why a scalar text is refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScalarError {
    /// Not a duration such as `30s`.
    #[error("expected a positive duration such as \"30s\"")]
    Duration,
    /// Not a size such as `1 MiB`.
    #[error("expected a size such as \"1 MiB\" or \"4096\"")]
    ByteSize,
    /// Not a date.
    #[error(
        "expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, \
         or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01"
    )]
    Date,
}

const UNITS: [(&str, u128); 8] = [
    ("ns", 1),
    ("us", 1_000),
    ("\u{b5}s", 1_000),
    ("\u{3bc}s", 1_000),
    ("ms", 1_000_000),
    ("s", 1_000_000_000),
    ("m", 60_000_000_000),
    ("h", 3_600_000_000_000),
];

/// Parse a Go duration string (`1m30s`, `.5s`, `+2h`) to nanoseconds.
fn parse_nanos(text: &str) -> Result<u64, ScalarError> {
    let mut rest = text.strip_prefix('+').unwrap_or(text);
    if rest == "0" {
        return Ok(0);
    }
    if rest.is_empty() {
        return Err(ScalarError::Duration);
    }
    let mut total: u128 = 0;
    while !rest.is_empty() {
        let int_len = rest.chars().take_while(char::is_ascii_digit).count();
        let (int_digits, after_int) = rest.split_at(int_len);
        let (frac_digits, after_frac) =
            after_int.strip_prefix('.').map_or(("", after_int), |tail| {
                tail.split_at(tail.chars().take_while(char::is_ascii_digit).count())
            });
        if int_digits.is_empty() && frac_digits.is_empty() {
            return Err(ScalarError::Duration);
        }
        let (_, nanos_per_unit) = UNITS
            .iter()
            .find(|(name, _)| after_frac.starts_with(name))
            .ok_or(ScalarError::Duration)?;
        let unit_name_len = UNITS
            .iter()
            .find(|(name, _)| after_frac.starts_with(name))
            .map_or(0, |(name, _)| name.len());
        let int_value = if int_digits.is_empty() {
            0
        } else {
            u128::from_str(int_digits).map_err(|_| ScalarError::Duration)?
        };
        let mut part = int_value
            .checked_mul(*nanos_per_unit)
            .ok_or(ScalarError::Duration)?;
        let mut scale: u128 = 1;
        let mut frac: u128 = 0;
        for digit in frac_digits.chars().take(18) {
            let d = u128::from(digit.to_digit(10).ok_or(ScalarError::Duration)?);
            frac = frac
                .checked_mul(10)
                .and_then(|f| f.checked_add(d))
                .ok_or(ScalarError::Duration)?;
            scale = scale.checked_mul(10).ok_or(ScalarError::Duration)?;
        }
        part = part
            .checked_add(
                frac.checked_mul(*nanos_per_unit)
                    .and_then(|v| v.checked_div(scale))
                    .ok_or(ScalarError::Duration)?,
            )
            .ok_or(ScalarError::Duration)?;
        total = total.checked_add(part).ok_or(ScalarError::Duration)?;
        rest = after_frac.get(unit_name_len..).unwrap_or("");
    }
    // a Go duration is an `int64` of nanoseconds
    i64::try_from(total)
        .map(i64::unsigned_abs)
        .map_err(|_| ScalarError::Duration)
}

/// A strictly positive duration written as a string (`"30s"`), as semaphore reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Duration(std::time::Duration);

impl Duration {
    /// The length of a Go duration string without a sign, zero included, which [`Duration`] does not take.
    pub(crate) fn parse_length(text: &str) -> Result<std::time::Duration, ScalarError> {
        parse_nanos(text).map(std::time::Duration::from_nanos)
    }

    /// The standard duration.
    #[must_use]
    pub const fn get(self) -> std::time::Duration {
        self.0
    }

    /// `length` to be written as a Go duration string; `None` for zero, which this type does not hold, and for more
    /// than `i64::MAX` nanoseconds, which no Go duration holds.
    ///
    /// ```
    /// use semaffore_config::Duration;
    ///
    /// let second = std::time::Duration::from_secs(1);
    /// assert_eq!(Duration::of(second).map(Duration::get), Some(second));
    /// assert_eq!(Duration::of(std::time::Duration::ZERO), None);
    /// ```
    #[must_use]
    pub fn of(length: std::time::Duration) -> Option<Self> {
        let longest = std::time::Duration::from_nanos(i64::MAX.unsigned_abs());
        if length.is_zero() || length > longest {
            None
        } else {
            Some(Self(length))
        }
    }
}

impl FromStr for Duration {
    type Err = ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match parse_nanos(text)? {
            0 => Err(ScalarError::Duration),
            n => Ok(Self(std::time::Duration::from_nanos(n))),
        }
    }
}

/// `whole.fraction`, the fraction without its last zeros and left out when it is zero.
fn decimal(value: u128, digits: usize) -> String {
    let text = format!("{value:0>width$}", width = digits.saturating_add(1));
    let (whole, fraction) = text
        .split_at_checked(text.len().saturating_sub(digits))
        .unwrap_or((&text, ""));
    match fraction.trim_end_matches('0') {
        "" => whole.to_owned(),
        fraction => format!("{whole}.{fraction}"),
    }
}

/// The text Go's `time.Duration` prints: `1m0s`, `1.5s`, `250ms`.
impl fmt::Display for Duration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const NANOS_PER_MINUTE: u128 = 60 * 1_000_000_000;
        let nanos = self.0.as_nanos();
        match nanos {
            0..1_000 => return write!(f, "{nanos}ns"),
            1_000..1_000_000 => return write!(f, "{}\u{b5}s", decimal(nanos, 3)),
            1_000_000..1_000_000_000 => return write!(f, "{}ms", decimal(nanos, 6)),
            _ => {}
        }
        let minutes = nanos / NANOS_PER_MINUTE;
        if minutes >= 60 {
            write!(f, "{}h", minutes / 60)?;
        }
        if minutes > 0 {
            write!(f, "{}m", minutes % 60)?;
        }
        write!(f, "{}s", decimal(nanos % NANOS_PER_MINUTE, 9))
    }
}

impl Serialize for Duration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

/// A duration that may be zero (`"0"`), used for `Delay` and `Retention` keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DelayOrZero(std::time::Duration);

impl DelayOrZero {
    /// The standard duration.
    #[must_use]
    pub const fn get(self) -> std::time::Duration {
        self.0
    }
}

impl FromStr for DelayOrZero {
    type Err = ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_nanos(text).map(|n| Self(std::time::Duration::from_nanos(n)))
    }
}

impl<'de> Deserialize<'de> for DelayOrZero {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::rules::strict_string(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

/// A size in bytes written as `4096`, `1 MiB`, `1.5k`, where `k`, `kb` count 1000 and `ki`, `kib` count 1024 (pkgs/bytesize).
/// The largest unit is `t`, as in the pattern that semaphore holds a size to (`byteSizePattern`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteSize(u64);

impl ByteSize {
    /// The number of bytes.
    #[must_use]
    pub const fn bytes(self) -> u64 {
        self.0
    }
}

impl FromStr for ByteSize {
    type Err = ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let digits_len = text.chars().take_while(char::is_ascii_digit).count();
        let (int_part, after_int) = text.split_at(digits_len);
        if int_part.is_empty() {
            return Err(ScalarError::ByteSize);
        }
        let (frac_part, tail) = match after_int.strip_prefix('.') {
            Some(t) => {
                let n = t.chars().take_while(char::is_ascii_digit).count();
                if n == 0 {
                    return Err(ScalarError::ByteSize);
                }
                t.split_at(n)
            }
            None => ("", after_int),
        };
        let tail = tail.strip_prefix(' ').unwrap_or(tail);
        let mut chars = tail.chars();
        let first = chars.next();
        let multiplier: u128 = match first {
            None if frac_part.is_empty() => 1,
            None => return Err(ScalarError::ByteSize),
            Some('b' | 'B') if frac_part.is_empty() => {
                if chars.next().is_some() {
                    return Err(ScalarError::ByteSize);
                }
                1
            }
            Some(c) => {
                let power: u32 = match c.to_ascii_lowercase() {
                    'k' => 1,
                    'm' => 2,
                    'g' => 3,
                    't' => 4,
                    _ => return Err(ScalarError::ByteSize),
                };
                let rest: String = chars.collect::<String>().to_ascii_lowercase();
                let base: u128 = match rest.as_str() {
                    "" | "b" => 1000,
                    "i" | "ib" => 1024,
                    _ => return Err(ScalarError::ByteSize),
                };
                base.checked_pow(power).ok_or(ScalarError::ByteSize)?
            }
        };
        let int_value = u128::from_str(int_part).map_err(|_| ScalarError::ByteSize)?;
        let mut bytes = int_value
            .checked_mul(multiplier)
            .ok_or(ScalarError::ByteSize)?;
        if !frac_part.is_empty() {
            let mut scale: u128 = 1;
            let mut frac: u128 = 0;
            for digit in frac_part.chars().take(18) {
                let d = u128::from(digit.to_digit(10).ok_or(ScalarError::ByteSize)?);
                frac = frac
                    .checked_mul(10)
                    .and_then(|f| f.checked_add(d))
                    .ok_or(ScalarError::ByteSize)?;
                scale = scale.checked_mul(10).ok_or(ScalarError::ByteSize)?;
            }
            let extra = frac
                .checked_mul(multiplier)
                .and_then(|v| v.checked_div(scale))
                .ok_or(ScalarError::ByteSize)?;
            bytes = bytes.checked_add(extra).ok_or(ScalarError::ByteSize)?;
        }
        u64::try_from(bytes)
            .map(Self)
            .map_err(|_| ScalarError::ByteSize)
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // a bare YAML integer is a size in bytes; take its source text
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

impl<'de> Deserialize<'de> for crate::date::UtcTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // a list or a map where a date belongs is refused with the reason of a date that does not read, as semaphore does
        String::deserialize(deserializer)
            .map_err(|_| D::Error::custom(ScalarError::Date))?
            .parse()
            .map_err(D::Error::custom)
    }
}
