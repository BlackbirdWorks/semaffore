#![no_main]

//! Fuzz target for the dates and durations of the documents: a written instant or duration reads as the value it was
//! written from (computed here without the reader's library), and any text that `jiff` reads too gives its instant.

use std::fmt::Write as _;

use arbitrary::{Arbitrary, Unstructured};
use jiff::Timestamp;
use jiff::civil::DateTime;
use jiff::tz::TimeZone;
use libfuzzer_sys::fuzz_target;
use semaffore_config::{Duration, Flags, UtcTime, parse_current_date_time};

const NANOS: i128 = 1_000_000_000;
/// The years 0000 to 9999, in seconds since the epoch.
const YEARS: std::ops::Range<i128> = -62_167_219_200..253_402_300_800;
const UNITS: [(&str, u128); 7] = [
    ("ns", 1),
    ("us", 1_000),
    ("\u{b5}s", 1_000),
    ("ms", 1_000_000),
    ("s", 1_000_000_000),
    ("m", 60_000_000_000),
    ("h", 3_600_000_000_000),
];

#[derive(Arbitrary, Debug)]
enum Form {
    Zulu,
    Offset { west: bool, hour: u8, minute: u8 },
    NoZone,
    Blank,
    DateOnly,
}

#[derive(Arbitrary, Debug)]
struct Date {
    year: u16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    fraction: Option<u32>,
    form: Form,
}

#[derive(Arbitrary, Debug)]
struct Input {
    date: Date,
    parts: Vec<(u32, Option<u16>, u8)>,
}

/// Days since 1970-01-01 of a day of the Gregorian calendar, counted year by 400 years (no calendar library).
const fn days(year: i128, month: i128, day: i128) -> i128 {
    let shifted = if month <= 2 { year - 1 } else { year };
    let era = shifted.div_euclid(400);
    let year_of_era = shifted.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year - 719_468
}

const fn days_in(year: u16, month: u8) -> u8 {
    match month {
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The text of a date, its instant when it is one, and whether it has a time and a zone (RFC 3339).
fn written(date: &Date) -> (String, Option<i128>, bool) {
    // one past the last value of each field, so that a field out of range is tried too
    let (year, month, day) = (date.year % 10_000, date.month % 14, date.day % 33);
    let (hour, minute, second) = (date.hour % 25, date.minute % 61, date.second % 61);
    let mut valid = (1..=12).contains(&month) && day >= 1 && day <= days_in(year, month);
    let mut text = format!("{year:04}-{month:02}-{day:02}");
    let midnight = days(year.into(), month.into(), day.into()) * 86_400;
    if matches!(date.form, Form::DateOnly) {
        return (text, valid.then_some(midnight * NANOS), false);
    }
    valid &= hour < 24 && minute < 60 && second < 60;
    let separator = if matches!(date.form, Form::Blank) {
        ' '
    } else {
        'T'
    };
    let _ = write!(text, "{separator}{hour:02}:{minute:02}:{second:02}");
    let nanos = date.fraction.map_or(0, |fraction| {
        let _ = write!(text, ".{fraction:010}");
        // ten digits: the last one is below a nanosecond
        i128::from(fraction / 10)
    });
    let mut offset = 0;
    match date.form {
        Form::Zulu => text.push('Z'),
        Form::Offset { west, hour, minute } => {
            let (hour, minute) = (hour % 24, minute % 60);
            let sign = if west { '-' } else { '+' };
            let _ = write!(text, "{sign}{hour:02}:{minute:02}");
            let ahead = i128::from(hour) * 3_600 + i128::from(minute) * 60;
            offset = if west { -ahead } else { ahead };
        }
        Form::NoZone | Form::Blank | Form::DateOnly => {}
    }
    let seconds =
        midnight + i128::from(hour) * 3_600 + i128::from(minute) * 60 + i128::from(second) - offset;
    let zoned = matches!(date.form, Form::Zulu | Form::Offset { .. });
    (text, valid.then_some(seconds * NANOS + nanos), zoned)
}

fn check_date(date: &Date) {
    let (text, instant, zoned) = written(date);
    assert_eq!(
        parse_current_date_time(&text),
        instant.filter(|_| zoned),
        "the date of a request {text:?}"
    );
    let want = instant.filter(|at| YEARS.contains(&at.div_euclid(NANOS)));
    let read = |text: &str| text.parse::<UtcTime>().ok().map(UtcTime::unix_nanos);
    assert_eq!(read(&text), want, "the date {text:?}");
    for scalar in [format!("\"{text}\""), text] {
        let file = format!("f: {{experimentation: {{start: {scalar}}}}}");
        let start = Flags::from_yaml_noting(&file).ok().and_then(|(flags, _)| {
            let window = flags.0.get("f")?.experimentation.as_deref().copied()?;
            window.start.map(UtcTime::unix_nanos)
        });
        assert_eq!(start, want, "the date in {file:?}");
    }
}

fn check_duration(parts: &[(u32, Option<u16>, u8)]) {
    let mut text = String::new();
    let mut total = 0_u128;
    for (whole, fraction, unit) in parts {
        let (name, nanos) = UNITS[usize::from(*unit) % UNITS.len()];
        let _ = write!(text, "{whole}");
        total += u128::from(*whole) * nanos;
        if let Some(fraction) = fraction {
            let _ = write!(text, ".{fraction:05}");
            total += u128::from(*fraction) * nanos / 100_000;
        }
        text.push_str(name);
    }
    // Go holds a duration in an `i64`; the documents take only one above zero
    let want = (1..=i64::MAX.unsigned_abs().into())
        .contains(&total)
        .then_some(total);
    let got = text.parse::<Duration>().ok().map(|d| d.get().as_nanos());
    assert_eq!(got, want, "the duration {text:?}");
}

/// A text that both this reader and `jiff` take is one instant.
fn check_text(text: &str) {
    if let Some(read) = parse_current_date_time(text)
        && let Ok(reference) = text.parse::<Timestamp>()
    {
        assert_eq!(read, reference.as_nanosecond(), "the instant {text:?}");
    }
    let Ok(read) = text.parse::<UtcTime>() else {
        return;
    };
    let zoned = text
        .get(10..)
        .is_some_and(|time| time.contains(['Z', '+', '-']));
    let reference = if zoned {
        text.parse::<Timestamp>()
    } else {
        text.parse::<DateTime>()
            .and_then(|local| TimeZone::UTC.to_timestamp(local))
    };
    if let Ok(reference) = reference {
        assert_eq!(
            read.unix_nanos(),
            reference.as_nanosecond(),
            "the instant {text:?}"
        );
    }
}

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        check_text(text);
        // the published pattern of a duration asks for a digit that is not zero
        if text.parse::<Duration>().is_ok() {
            assert!(
                text.contains(|c: char| ('1'..='9').contains(&c)),
                "{text:?}"
            );
        }
    }
    if let Ok(input) = Input::arbitrary(&mut Unstructured::new(data)) {
        check_date(&input.date);
        check_duration(&input.parts);
    }
});
