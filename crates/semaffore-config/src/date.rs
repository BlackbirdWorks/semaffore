//! Reading a date the way semaphore does: the layouts of its date type (RFC 3339 with or without a zone, a date), the
//! extra forms its YAML reader takes for an unquoted timestamp, and plain RFC 3339 for `currentDateTime`.
//! An instant is whole nanoseconds since the Unix epoch, in an `i128`: the 0000..=9999 years that semaphore reads
//! are wider than the range of `jiff::Timestamp`.

use std::str::FromStr;

use jiff::civil;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
/// 0000-01-01T00:00:00Z, in seconds since the epoch.
const FIRST_SECOND: i128 = -62_167_219_200;
/// 10000-01-01T00:00:00Z, in seconds since the epoch (the first second that is out of range).
const END_SECOND: i128 = 253_402_300_800;

/// One layout: which separator, whether the fields may lose their leading zero, whether a zone is read.
struct Layout {
    /// The byte between the date and the time; `None` for a date alone.
    separator: Option<u8>,
    /// Month, day, minute and second may be written with one digit (the hour always may).
    loose: bool,
    /// A zone (`Z` or `+hh:mm`) is required after the time.
    zone: bool,
}

const fn layout(separator: Option<u8>, loose: bool, zone: bool) -> Layout {
    Layout {
        separator,
        loose,
        zone,
    }
}

/// The forms of semaphore's own date type, which a quoted YAML text, a JSON string and a TOML string use.
const OWN: [Layout; 4] = [
    layout(Some(b'T'), false, true),
    layout(Some(b'T'), false, false),
    layout(Some(b' '), false, false),
    layout(None, false, false),
];

/// The forms that semaphore's YAML library reads as a timestamp when the text is not quoted.
const YAML: [Layout; 4] = [
    layout(Some(b'T'), true, true),
    layout(Some(b't'), true, true),
    layout(Some(b' '), true, false),
    layout(None, true, false),
];

/// A byte cursor over the text.
struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn peek(&self, at: usize) -> Option<u8> {
        self.0.get(at).copied()
    }

    fn skip(&mut self, count: usize) {
        self.0 = self.0.get(count..).unwrap_or_default();
    }

    fn byte(&mut self, want: u8) -> Option<()> {
        (self.peek(0) == Some(want)).then(|| self.skip(1))
    }

    /// Exactly `count` digits.
    fn fixed(&mut self, count: usize) -> Option<i64> {
        let digits = self.0.get(..count)?;
        let mut value: i64 = 0;
        for d in digits {
            value = value
                .checked_mul(10)?
                .checked_add(i64::from(d.checked_sub(b'0').filter(|v| *v < 10)?))?;
        }
        self.skip(count);
        Some(value)
    }

    /// One digit, or two when the next byte is a digit as well.
    fn flexible(&mut self) -> Option<i64> {
        if self.peek(1).is_some_and(|b| b.is_ascii_digit()) {
            self.fixed(2)
        } else {
            self.fixed(1)
        }
    }

    fn field(&mut self, loose: bool) -> Option<i64> {
        if loose {
            self.flexible()
        } else {
            self.fixed(2)
        }
    }

    /// A fraction of a second: a point or a comma, then digits; past nine digits the rest is cut.
    fn fraction(&mut self) -> i128 {
        if !matches!(self.peek(0), Some(b'.' | b','))
            || !self.peek(1).is_some_and(|b| b.is_ascii_digit())
        {
            return 0;
        }
        self.skip(1);
        let mut nanos: i128 = 0;
        let mut scale: i128 = NANOS_PER_SECOND;
        while let Some(digit) = self.peek(0).filter(u8::is_ascii_digit) {
            self.skip(1);
            scale = scale.checked_div(10).unwrap_or(0);
            nanos =
                nanos.saturating_add(i128::from(digit.saturating_sub(b'0')).saturating_mul(scale));
        }
        nanos
    }
}

/// The separator and the time after a date, in seconds since midnight.
fn time_of_day(cur: &mut Cursor<'_>, separator: u8, loose: bool) -> Option<i128> {
    cur.byte(separator)?;
    if separator == b' ' {
        // Go's `time.Parse` takes a run of spaces for one space of the layout
        while cur.byte(b' ').is_some() {}
    }
    let hour = cur.flexible()?;
    cur.byte(b':')?;
    let minute = cur.field(loose)?;
    cur.byte(b':')?;
    let second = cur.field(loose)?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some(
        i128::from(hour)
            .saturating_mul(3_600)
            .saturating_add(i128::from(minute).saturating_mul(60))
            .saturating_add(i128::from(second)),
    )
}

/// A numeric zone such as `+01:00`, in seconds east of UTC.
fn zone_offset(cur: &mut Cursor<'_>) -> Option<i128> {
    let sign: i128 = match cur.peek(0)? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    cur.skip(1);
    let zone_hour = cur.fixed(2)?;
    cur.byte(b':')?;
    let zone_minute = cur.fixed(2)?;
    if zone_hour > 24 || zone_minute > 60 {
        return None;
    }
    let seconds = i128::from(zone_hour)
        .saturating_mul(3_600)
        .saturating_add(i128::from(zone_minute).saturating_mul(60));
    Some(sign.saturating_mul(seconds))
}

/// The instant of the fields of a date, in nanoseconds since the epoch.
#[inline]
const fn epoch_nanos(date_seconds: i128, since_midnight: i128, offset: i128, nanos: i128) -> i128 {
    date_seconds
        .saturating_add(since_midnight)
        .saturating_sub(offset)
        .saturating_mul(NANOS_PER_SECOND)
        .saturating_add(nanos)
}

fn read(text: &str, form: &Layout) -> Option<i128> {
    let mut cur = Cursor(text.as_bytes());
    let year = cur.fixed(4)?;
    cur.byte(b'-')?;
    let month = cur.field(form.loose)?;
    cur.byte(b'-')?;
    let day = cur.field(form.loose)?;
    let date = civil::Date::new(
        i16::try_from(year).ok()?,
        i8::try_from(month).ok()?,
        i8::try_from(day).ok()?,
    )
    .ok()?;
    let epoch_seconds = civil::date(1970, 1, 1).duration_until(date).as_secs();
    let (mut since_midnight, mut nanos, mut offset) = (0_i128, 0_i128, 0_i128);
    if let Some(separator) = form.separator {
        since_midnight = time_of_day(&mut cur, separator, form.loose)?;
        nanos = cur.fraction();
        if form.zone && cur.byte(b'Z').is_none() {
            offset = zone_offset(&mut cur)?;
        }
    }
    let date_seconds = i128::from(epoch_seconds);
    cur.0
        .is_empty()
        .then_some(epoch_nanos(date_seconds, since_midnight, offset, nanos))
}

/// A date of a flag document, as a configuration reads it: a text without a zone is UTC. The result is in nanoseconds
/// since the epoch; an instant outside the years 0000 to 9999 is refused.
fn parse_utc(text: &str) -> Option<i128> {
    OWN.iter()
        .chain(YAML.iter())
        .find_map(|form| read(text, form))
        .filter(|nanos| {
            let second = nanos.div_euclid(NANOS_PER_SECOND);
            (FIRST_SECOND..END_SECOND).contains(&second)
        })
}

/// A `currentDateTime` of a request, in nanoseconds since the epoch: RFC 3339 with a zone and nothing else, as
/// semaphore reads it. No range limit.
#[must_use]
pub fn parse_current_date_time(text: &str) -> Option<i128> {
    read(text, &OWN[0])
}

/// A date or date-time. A text without a zone is UTC; the machine zone is never read.
///
/// The instant is whole nanoseconds since the Unix epoch, as `i128`: semaphore reads the years 0000 to 9999, which is
/// wider than `jiff::Timestamp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct UtcTime(i128);

impl UtcTime {
    /// The instant, in nanoseconds since the Unix epoch (UTC).
    #[must_use]
    pub const fn unix_nanos(self) -> i128 {
        self.0
    }
}

impl FromStr for UtcTime {
    type Err = crate::ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_utc(text).map(Self).ok_or(crate::ScalarError::Date)
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every byte slice up to 8 bytes and `count` in `1..=4`, `Cursor::fixed` never overflows and fits in `0..10^count`; `Cursor::fraction` returns `0 <= nanos < 1_000_000_000`.
    #[kani::proof]
    #[kani::unwind(10)]
    fn date_cursor_fixed_and_fraction() {
        let bytes: [u8; 8] = kani::any();
        let len: usize = kani::any();
        let count: usize = kani::any();
        kani::assume(len <= bytes.len());
        kani::assume((1..=4).contains(&count));
        let slice = bytes.get(..len).unwrap_or_default();

        let mut cur = Cursor(slice);
        if let Some(value) = cur.fixed(count) {
            let limit = match count {
                1 => 10,
                2 => 100,
                3 => 1_000,
                _ => 10_000,
            };
            assert!((0..limit).contains(&value));
        }

        let mut frac = Cursor(slice);
        let nanos = frac.fraction();
        assert!((0..NANOS_PER_SECOND).contains(&nanos));
    }

    /// For every byte slice up to 10 bytes, `time_of_day` stays in `0..86_400` and `zone_offset` stays in `-90_000..=90_000`.
    #[kani::proof]
    #[kani::unwind(12)]
    fn date_time_and_zone_arithmetic() {
        let bytes: [u8; 10] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let slice = bytes.get(..len).unwrap_or_default();
        let sep: u8 = if kani::any() { b'T' } else { b' ' };
        let loose: bool = kani::any();

        let mut tcur = Cursor(slice);
        if let Some(secs) = time_of_day(&mut tcur, sep, loose) {
            assert!((0..86_400).contains(&secs));
        }

        let mut zcur = Cursor(slice);
        if let Some(offset) = zone_offset(&mut zcur) {
            assert!((-90_000..=90_000).contains(&offset));
        }
    }

    /// For every epoch second in years 0000..9999 and valid time, offset and fraction fields, `epoch_nanos` gives the checked result: nothing overflows `i128` or saturates.
    #[kani::proof]
    fn date_epoch_assembly_no_overflow() {
        let epoch_seconds: i128 = kani::any();
        let since_midnight: i128 = kani::any();
        let offset: i128 = kani::any();
        let nanos: i128 = kani::any();
        kani::assume((FIRST_SECOND..END_SECOND).contains(&epoch_seconds));
        kani::assume((0..86_400).contains(&since_midnight));
        kani::assume((-90_000..=90_000).contains(&offset));
        kani::assume((0..NANOS_PER_SECOND).contains(&nanos));

        let total = epoch_seconds
            .checked_add(since_midnight)
            .and_then(|s| s.checked_sub(offset))
            .and_then(|s| s.checked_mul(NANOS_PER_SECOND))
            .and_then(|n| n.checked_add(nanos));
        assert!(total == Some(epoch_nanos(epoch_seconds, since_midnight, offset, nanos)));
    }
}
