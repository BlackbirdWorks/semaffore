//! Scalar types of the documents: durations, byte sizes and UTC times.

use std::str::FromStr;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::{Deserialize, Deserializer, de::Error as _};

/// Why a scalar text is refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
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
    u64::try_from(total).map_err(|_| ScalarError::Duration)
}

/// A strictly positive duration written as a string (`"30s"`), as semaphore reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Duration(std::time::Duration);

impl Duration {
    /// The standard duration.
    #[must_use]
    pub const fn get(self) -> std::time::Duration {
        self.0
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
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

/// A size in bytes written as `4096`, `1 MiB`, `1.5k`, where `k`, `kb` count 1000 and `ki`, `kib` count 1024 (pkgs/bytesize).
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
                    'p' => 5,
                    'e' => 6,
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

/// A date or date-time. A text without a zone is UTC; the machine zone is never read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcTime(DateTime<Utc>);

impl UtcTime {
    /// The instant, in UTC.
    #[must_use]
    pub const fn get(self) -> DateTime<Utc> {
        self.0
    }
}

impl FromStr for UtcTime {
    type Err = ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let instant = if let Ok(with_zone) = DateTime::parse_from_rfc3339(text) {
            with_zone.with_timezone(&Utc)
        } else if let Ok(naive) = NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
            .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f"))
        {
            naive.and_utc()
        } else if let Ok(day) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
            day.and_time(chrono::NaiveTime::MIN).and_utc()
        } else {
            return Err(ScalarError::Date);
        };
        let year = chrono::Datelike::year(&instant);
        if (0..=9999).contains(&year) {
            Ok(Self(instant))
        } else {
            Err(ScalarError::Date)
        }
    }
}

impl<'de> Deserialize<'de> for UtcTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}
