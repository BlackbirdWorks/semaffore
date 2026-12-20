//! The configuration a bulk evaluation names: port of semaphore `internal/relay/configsync` (`Target`, `FromRequest`,
//! `parseLastModified`, `Target.Behind`).
//!
//! The parameters travel in the query of the bulk call, `flagConfigEtag` and `flagConfigLastModified`; the single
//! evaluation ignores them. A value that cannot be read is as if it was not sent: a request is never refused for it.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_core::state::{FlagSetState, Snapshot};

const QUERY_ETAG: &str = "flagConfigEtag";
const QUERY_LAST_MODIFIED: &str = "flagConfigLastModified";

/// The configuration a request names. The tag is bytes, as a Go string is: a percent escape that is not UTF-8 is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    etag: Vec<u8>,
    /// Unix seconds of `flagConfigLastModified`.
    modified: Option<i64>,
}

impl Target {
    /// The parameters of a raw query; none when it carries neither of them. The text is searched before it is parsed,
    /// so a query of another kind costs no allocation.
    #[must_use]
    pub fn from_query(raw: &str) -> Option<Self> {
        // a name can be escaped (`%66lagConfigEtag`), so a query with an escape is read too
        if !raw.contains("flagConfig") && !raw.contains('%') {
            return None;
        }
        let mut etag: Option<Vec<u8>> = None;
        let mut modified: Option<Vec<u8>> = None;
        for pair in raw.split('&') {
            // `url.ParseQuery` refuses a pair with a semicolon
            if pair.contains(';') {
                continue;
            }
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            // as `url.ParseQuery`: a pair that does not decode is dropped, the first value of a name is the one read
            let (Some(name), Some(value)) = (decode(name), decode(value)) else {
                continue;
            };
            if name == QUERY_ETAG.as_bytes() {
                etag.get_or_insert(value);
            } else if name == QUERY_LAST_MODIFIED.as_bytes() {
                modified.get_or_insert(value);
            }
        }
        let target = Self {
            etag: etag.unwrap_or_default(),
            modified: modified.as_deref().and_then(parse_last_modified),
        };
        (!target.etag.is_empty() || target.modified.is_some()).then_some(target)
    }

    /// `Target.Behind`: the flag set serves another configuration than the one named. The tag decides when it is sent;
    /// otherwise the configuration is behind when it was built before the named date (whole seconds). A configuration
    /// with no date cannot be compared.
    #[must_use]
    pub fn behind(&self, version: &str, date: Option<Timestamp>) -> bool {
        if !self.etag.is_empty() {
            return self.etag != version.as_bytes();
        }
        matches!((self.modified, date), (Some(named), Some(date)) if named > date.as_second())
    }
}

/// Unix seconds or an RFC 3339 date-time; anything else is as if it was not sent (`parseLastModified`).
fn parse_last_modified(value: &[u8]) -> Option<i64> {
    if value.is_empty() {
        return None;
    }
    // `strconv.ParseInt`: an optional sign and decimal digits
    if let Ok(text) = std::str::from_utf8(value)
        && let Ok(seconds) = text.parse::<i64>()
    {
        return (seconds >= 0).then_some(seconds);
    }
    rfc3339(value)
}

/// `time.Parse(time.RFC3339, value)` and its `Unix()`: `YYYY-MM-DDTH:MM:SS` (the hour has one or two digits), an optional fraction (`.` or `,` and any
/// number of digits, dropped), then `Z` or `+hh:mm` / `-hh:mm`. Month 1-12, a day the month has, hour 0-23, minute and
/// second 0-59; a zone hour up to 24 and a zone minute up to 60, as Go's generic reader takes them.
fn rfc3339(value: &[u8]) -> Option<i64> {
    let digits = |from: usize, count: usize| -> Option<i64> {
        let part = value.get(from..from.checked_add(count)?)?;
        part.iter().try_fold(0_i64, |sum, byte| {
            let digit = char::from(*byte).to_digit(10)?;
            sum.checked_mul(10)?.checked_add(i64::from(digit))
        })
    };
    let at = |index: usize| value.get(index).copied();
    let (year, month, day) = (digits(0, 4)?, digits(5, 2)?, digits(8, 2)?);
    // Go reads the hour with one or two digits (`getnum` not fixed); minute and second take two
    let hour_len = if at(12) == Some(b':') { 1 } else { 2 };
    let colon = 11_usize.checked_add(hour_len)?;
    let minute_at = colon.checked_add(1)?;
    let colon2 = colon.checked_add(3)?;
    let second_at = colon.checked_add(4)?;
    let (hour, minute, second) = (
        digits(11, hour_len)?,
        digits(minute_at, 2)?,
        digits(second_at, 2)?,
    );
    if at(4)? != b'-'
        || at(7)? != b'-'
        || at(10)? != b'T'
        || at(colon)? != b':'
        || at(colon2)? != b':'
    {
        return None;
    }
    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    if day < 1 || day > days_in(year, month) {
        return None;
    }
    let mut rest = value.get(colon.checked_add(6)?..)?;
    if let [b'.' | b',', first, ..] = rest
        && first.is_ascii_digit()
    {
        let used = rest
            .iter()
            .skip(1)
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        rest = rest.get(used.checked_add(1)?..)?;
    }
    let offset = match rest {
        [b'Z'] => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let zone = |a: &u8, b: &u8| -> Option<i64> {
                let a = i64::from(char::from(*a).to_digit(10)?);
                let b = i64::from(char::from(*b).to_digit(10)?);
                a.checked_mul(10)?.checked_add(b)
            };
            let (hours, minutes) = (zone(h1, h2)?, zone(m1, m2)?);
            if hours > 24 || minutes > 60 {
                return None;
            }
            let seconds = hours
                .checked_mul(60)?
                .checked_add(minutes)?
                .checked_mul(60)?;
            if *sign == b'-' {
                seconds.checked_neg()?
            } else {
                seconds
            }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day)?;
    days.checked_mul(86_400)?
        .checked_add(hour.checked_mul(3600)?)?
        .checked_add(minute.checked_mul(60)?)?
        .checked_add(second)?
        .checked_sub(offset)
}

const fn days_in(year: i64, month: i64) -> i64 {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    let year = if month <= 2 {
        year.checked_sub(1)?
    } else {
        year
    };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let shifted = if month > 2 {
        month.checked_sub(3)?
    } else {
        month.checked_add(9)?
    };
    let day_of_year = shifted
        .checked_mul(153)?
        .checked_add(2)?
        .div_euclid(5)
        .checked_add(day.checked_sub(1)?)?;
    let day_of_era = year_of_era
        .checked_mul(365)?
        .checked_add(year_of_era.div_euclid(4))?
        .checked_sub(year_of_era.div_euclid(100))?
        .checked_add(day_of_year)?;
    era.checked_mul(146_097)?
        .checked_add(day_of_era)?
        .checked_sub(719_468)
}

/// Percent decoding of a query part, `+` as a space; none for a bad escape. The bytes are kept as they decode.
fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'%' => {
                let high = hex(bytes.next()?)?;
                let low = hex(bytes.next()?)?;
                out.push((high << 4) | low);
            }
            b'+' => out.push(b' '),
            other => out.push(other),
        }
    }
    Some(out)
}

fn hex(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// When the flag set was last changed, as the relay saw it. The merged public flag set has the newest of the keyless
/// flag sets it merges.
fn modified_of(snapshot: &Snapshot, set: &Arc<FlagSetState>) -> Option<Timestamp> {
    let modified = snapshot.modified();
    if snapshot
        .public()
        .is_some_and(|public| Arc::ptr_eq(&public, set))
    {
        return snapshot
            .sets()
            .filter(|keyless| keyless.api_keys.is_empty())
            .filter_map(|keyless| modified.get(&keyless.name))
            .max()
            .copied();
    }
    modified.get(&set.name).copied()
}

/// `behind` of the bulk handler: the flag set serves another configuration than the request names. A request with no
/// flag set is not behind.
#[must_use]
pub fn behind(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>, target: &Target) -> bool {
    set.is_some_and(|set| target.behind(&set.version, modified_of(snapshot, set)))
}

/// The slot of a check and the flag sets it looks at.
///
/// The flag set itself (slot: its name), and for the merged public flag set every keyless flag set it merges (slot
/// `""`, which does not change with the members; semaphore `RefreshFlagSet("")`).
#[must_use]
pub fn names_of(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>) -> (String, Vec<String>) {
    let Some(set) = set else {
        return (String::new(), Vec::new());
    };
    if snapshot
        .public()
        .is_some_and(|public| Arc::ptr_eq(&public, set))
    {
        let keyless = snapshot
            .sets()
            .filter(|keyless| keyless.api_keys.is_empty())
            .map(|keyless| keyless.name.clone())
            .collect();
        return (String::new(), keyless);
    }
    (set.name.clone(), vec![set.name.clone()])
}
