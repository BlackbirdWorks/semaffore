//! How a scalar resolves: its tag, its type and the value it stands for.

use super::super::events::ScalarStyle;
use super::{MISFIT, Scalar, TIMESTAMP, UNSIGNED, Values};
use std::fmt::Write as _;
use yaml_serde::Number;
use yaml_serde::Value;

/// What a scalar resolves to.
#[derive(Debug, PartialEq)]
pub(super) enum Resolved {
    Null,
    Bool(bool),
    Str(String),
    Int(i64),
    /// Above `i64::MAX`: an unsigned integer, which a variation does not accept.
    Unsigned(u64),
    Float(f64),
    Time(Stamp),
    Merge,
}

/// A timestamp as `yaml.v3` reads it, served as Go formats a `time.Time` in JSON.
#[derive(Debug, PartialEq)]
pub(super) struct Stamp(String);

/// The tag of a scalar as `yaml.v3` keeps it in the node: the tag written, else `!!str` for a quoted or block scalar,
/// else what its text resolves to.
pub(super) fn node_tag(scalar: &Scalar) -> String {
    match scalar.tag.as_deref() {
        Some(tag) if tag != "!" => tag.to_owned(),
        _ if scalar.style != ScalarStyle::Plain => "!!str".to_owned(),
        _ => resolve("", &scalar.text).map_or_else(|()| "!!str".to_owned(), |(tag, _)| tag),
    }
}

/// The value of a scalar: a string for a tag `!!str`, a quoted or block scalar without a tag, else `resolve`.
pub(super) fn scalar_value(scalar: &Scalar) -> Result<Resolved, ()> {
    let tag = node_tag(scalar);
    let indicated = tag == "!!str";
    if indicated {
        return Ok(Resolved::Str(scalar.text.clone()));
    }
    resolve(&tag, &scalar.text).map(|(_, resolved)| resolved)
}

pub(super) fn is_resolvable(tag: &str) -> bool {
    matches!(
        tag,
        "" | "!!str" | "!!bool" | "!!int" | "!!float" | "!!null" | "!!timestamp"
    )
}

/// `resolve` of yaml.v3: the tag the text resolves to and its value; an error where yaml.v3 fails to decode.
pub(super) fn resolve(tag: &str, text: &str) -> Result<(String, Resolved), ()> {
    if !is_resolvable(tag) {
        return Ok((tag.to_owned(), Resolved::Str(text.to_owned())));
    }
    let (rtag, value) = resolve_text(tag, text);
    match (tag, rtag) {
        ("" | "!!str", _) => Ok((rtag.to_owned(), value)),
        (want, got) if want == got => Ok((rtag.to_owned(), value)),
        ("!!float", "!!int") => match value {
            Resolved::Int(n) => Ok(("!!float".to_owned(), Resolved::Float(float_of(n)))),
            Resolved::Null
            | Resolved::Bool(_)
            | Resolved::Str(_)
            | Resolved::Unsigned(_)
            | Resolved::Float(_)
            | Resolved::Time(_)
            | Resolved::Merge => Err(()),
        },
        _ => Err(()),
    }
}

/// `float64(n)`: the nearest float, ties to even, which the decimal parse gives too.
pub(super) fn float_of(n: i64) -> f64 {
    n.to_string().parse().unwrap_or(f64::NAN)
}

pub(super) fn resolve_text(tag: &str, text: &str) -> (&'static str, Resolved) {
    let first = text.as_bytes().first().copied();
    let hint = match first {
        None => b'N',
        Some(b'+' | b'-') => b'S',
        Some(b'0'..=b'9') => b'D',
        Some(b'y' | b'Y' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'o' | b'O' | b'~' | b'<') => {
            b'M'
        }
        Some(b'.') => b'.',
        Some(_) => 0,
    };
    if hint == 0 || tag == "!!str" {
        return ("!!str", Resolved::Str(text.to_owned()));
    }
    if let Some(item) = resolve_map(text) {
        return item;
    }
    match hint {
        b'.' => {
            if let Ok(f) = text.parse::<f64>()
                && f.is_finite()
            {
                return ("!!float", Resolved::Float(f));
            }
        }
        b'D' | b'S' => {
            if let Some(found) = resolve_number(tag, text) {
                return found;
            }
        }
        _ => {}
    }
    ("!!str", Resolved::Str(text.to_owned()))
}

pub(super) fn resolve_map(text: &str) -> Option<(&'static str, Resolved)> {
    Some(match text {
        "true" | "True" | "TRUE" => ("!!bool", Resolved::Bool(true)),
        "false" | "False" | "FALSE" => ("!!bool", Resolved::Bool(false)),
        "" | "~" | "null" | "Null" | "NULL" => ("!!null", Resolved::Null),
        ".nan" | ".NaN" | ".NAN" => ("!!float", Resolved::Float(f64::NAN)),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => {
            ("!!float", Resolved::Float(f64::INFINITY))
        }
        "-.inf" | "-.Inf" | "-.INF" => ("!!float", Resolved::Float(f64::NEG_INFINITY)),
        "<<" => ("!!merge", Resolved::Merge),
        _ => return None,
    })
}

pub(super) fn resolve_number(tag: &str, text: &str) -> Option<(&'static str, Resolved)> {
    if (tag.is_empty() || tag == "!!timestamp")
        && let Some(stamp) = parse_timestamp(text)
    {
        return Some(("!!timestamp", Resolved::Time(Stamp(stamp))));
    }
    let plain: String = text.chars().filter(|c| *c != '_').collect();
    match parse_int(&plain) {
        Some(Int::Fits(n)) => return Some(("!!int", Resolved::Int(n))),
        Some(Int::Unsigned(n)) => return Some(("!!int", Resolved::Unsigned(n))),
        None => {}
    }
    if is_yaml_float(&plain)
        && let Ok(f) = plain.parse::<f64>()
        && f.is_finite()
    {
        return Some(("!!float", Resolved::Float(f)));
    }
    None
}

pub(super) enum Int {
    Fits(i64),
    Unsigned(u64),
}

/// `strconv.ParseInt(s, 0, 64)` and then `ParseUint(s, 0, 64)`.
pub(super) fn parse_int(plain: &str) -> Option<Int> {
    let (negative, body) = match plain.as_bytes().first()? {
        b'-' => (true, plain.get(1..)?),
        b'+' => (false, plain.get(1..)?),
        _ => (false, plain),
    };
    let (radix, digits) = match body.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, body.get(2..)?),
        [b'0', b'b' | b'B', ..] => (2, body.get(2..)?),
        [b'0', b'o' | b'O', ..] => (8, body.get(2..)?),
        [b'0', _, ..] => (8, body.get(1..)?),
        _ => (10, body),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    let magnitude = u128::from_str_radix(digits, radix).ok()?;
    if negative {
        let n = i128::try_from(magnitude).ok()?.checked_neg()?;
        return i64::try_from(n).ok().map(Int::Fits);
    }
    if let Ok(n) = i64::try_from(magnitude) {
        return Some(Int::Fits(n));
    }
    // `ParseUint` takes no sign, so a signed text above `i64::MAX` is a float
    if plain.starts_with('+') {
        return None;
    }
    u64::try_from(magnitude).ok().map(Int::Unsigned)
}

/// `^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$`
pub(super) fn is_yaml_float(s: &str) -> bool {
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (mantissa, exponent) = s
        .split_once(['e', 'E'])
        .map_or((s, None), |(mantissa, exponent)| (mantissa, Some(exponent)));
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = match mantissa.split_once('.') {
        None => digits(mantissa),
        Some(("", fraction)) => digits(fraction),
        Some((whole, fraction)) => digits(whole) && (fraction.is_empty() || digits(fraction)),
    };
    let exponent_ok = exponent.is_none_or(|e| digits(e.strip_prefix(['-', '+']).unwrap_or(e)));
    mantissa_ok && exponent_ok
}

/// The value of a scalar as the walker of semaphore lets it into a free-form position: a tag outside the core scalars,
/// NaN and infinity are refused; a timestamp and an unsigned integer are refused as the whole value of a variation.
pub(super) fn scalar_to_value(scalar: &Scalar, top: Values) -> Result<Value, &'static str> {
    let tag = node_tag(scalar);
    if !matches!(
        tag.as_str(),
        "!!str" | "!!bool" | "!!timestamp" | "!!int" | "!!null" | "!!float"
    ) {
        return Err("a variation has a type that is not a flag value");
    }
    let resolved = scalar_value(scalar).map_err(|()| MISFIT)?;
    Ok(match resolved {
        Resolved::Null => Value::Null,
        Resolved::Bool(b) => Value::Bool(b),
        Resolved::Int(n) => Value::Number(Number::from(n)),
        Resolved::Unsigned(_) if top == Values::Variation => {
            return Err(UNSIGNED);
        }
        Resolved::Unsigned(n) => Value::Number(Number::from(n)),
        Resolved::Float(f) if !f.is_finite() => return Err("a number is not finite"),
        Resolved::Float(f) => float_value(f),
        Resolved::Time(_) if top == Values::Variation => return Err(TIMESTAMP),
        Resolved::Time(Stamp(text)) if top == Values::Metadata => {
            Value::Tagged(Box::new(yaml_serde::value::TaggedValue {
                tag: yaml_serde::value::Tag::new("timestamp"),
                value: Value::String(text),
            }))
        }
        Resolved::Str(text) | Resolved::Time(Stamp(text)) => Value::String(text),
        Resolved::Merge => return Err("a merge indicator is not a value"),
    })
}

/// semaphore serves a float that has no fraction without one (`1000`); a whole float is kept as an integer so the
/// served text is the same. Negative zero stays a float: Go writes it as `-0`, an integer has no sign for it.
pub(super) fn float_value(f: f64) -> Value {
    let negative_zero = f == 0.0 && f.is_sign_negative();
    let whole = (f.fract() == 0.0 && f.abs() < 9e15 && !negative_zero)
        .then(|| format!("{f}").parse::<i64>().ok())
        .flatten();
    whole.map_or_else(
        || Value::Number(Number::from(f)),
        |n| Value::Number(Number::from(n)),
    )
}

/// `parseTimestamp` of yaml.v3 and the JSON text of the `time.Time` it gives.
pub(super) fn parse_timestamp(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let lead = b.iter().take_while(|c| c.is_ascii_digit()).count();
    if lead != 4 || lead == b.len() || b.get(4) != Some(&b'-') {
        return None;
    }
    let mut cur = Cursor { rest: b };
    cur.timestamp()
}

pub(super) struct Cursor<'a> {
    pub(super) rest: &'a [u8],
}

pub(super) fn digit_value(n: u32, digit: u8) -> u32 {
    n.saturating_mul(10)
        .saturating_add(u32::from(digit.saturating_sub(b'0')))
}

impl Cursor<'_> {
    pub(super) const fn peek(&self) -> Option<u8> {
        self.rest.first().copied()
    }

    pub(super) fn bump(&mut self) {
        self.rest = self.rest.get(1..).unwrap_or_default();
    }

    pub(super) fn eat(&mut self, c: u8) -> bool {
        let hit = self.peek() == Some(c);
        if hit {
            self.bump();
        }
        hit
    }

    /// One or two digits (Go `getnum` without a fixed width), within `lo..=hi`.
    pub(super) fn num(&mut self, lo: u32, hi: u32) -> Option<u32> {
        let mut n = 0u32;
        let mut width = 0u8;
        while width < 2 {
            let Some(d) = self.peek().filter(u8::is_ascii_digit) else {
                break;
            };
            n = digit_value(n, d);
            self.bump();
            width = width.saturating_add(1);
        }
        (width > 0 && (lo..=hi).contains(&n)).then_some(n)
    }

    pub(super) fn fixed(&mut self, width: usize) -> Option<u32> {
        let (digits, rest) = self.rest.split_at_checked(width)?;
        if !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
        self.rest = rest;
        Some(digits.iter().fold(0, |n, d| digit_value(n, *d)))
    }

    pub(super) fn timestamp(&mut self) -> Option<String> {
        let year = self.fixed(4)?;
        if !self.eat(b'-') {
            return None;
        }
        let month = self.num(1, 12)?;
        if !self.eat(b'-') {
            return None;
        }
        let leap =
            year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
        let days = match month {
            2 if leap => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        let day = self.num(1, days)?;
        let mut text = format!("{year:04}-{month:02}-{day:02}");
        match self.peek() {
            None => text.push_str("T00:00:00Z"),
            Some(b'T' | b't') => {
                self.bump();
                let clock = self.clock()?;
                let zone = self.zone()?;
                self.peek().is_none().then_some(())?;
                write!(text, "T{clock}{zone}").ok()?;
            }
            Some(b' ') => {
                // Go's `time.Parse` takes a run of spaces for the one space of the layout
                while self.eat(b' ') {}
                let clock = self.clock()?;
                self.peek().is_none().then_some(())?;
                write!(text, "T{clock}Z").ok()?;
            }
            Some(_) => return None,
        }
        Some(text)
    }

    /// `hh:mm:ss` and the fraction without its trailing zeros, as `RFC3339Nano` writes it.
    pub(super) fn clock(&mut self) -> Option<String> {
        let hour = self.num(0, 23)?;
        if !self.eat(b':') {
            return None;
        }
        let minute = self.num(0, 59)?;
        if !self.eat(b':') {
            return None;
        }
        let second = self.num(0, 59)?;
        let mut text = format!("{hour:02}:{minute:02}:{second:02}");
        let fraction = matches!(self.peek(), Some(b'.' | b','))
            && self.rest.get(1).is_some_and(u8::is_ascii_digit);
        if fraction {
            self.bump();
            let mut digits = String::new();
            while let Some(d) = self.peek().filter(u8::is_ascii_digit) {
                digits.push(char::from(d));
                self.bump();
            }
            digits.truncate(9);
            let trimmed = digits.trim_end_matches('0');
            if !trimmed.is_empty() {
                text.push('.');
                text.push_str(trimmed);
            }
        }
        Some(text)
    }

    pub(super) fn zone(&mut self) -> Option<String> {
        if self.eat(b'Z') {
            return Some("Z".to_owned());
        }
        let sign = if self.eat(b'+') {
            '+'
        } else if self.eat(b'-') {
            '-'
        } else {
            return None;
        };
        let hours = self.fixed(2)?;
        if !self.eat(b':') {
            return None;
        }
        let minutes = self.fixed(2)?;
        (hours <= 24 && minutes <= 60).then_some(())?;
        if hours == 0 && minutes == 0 {
            return Some("Z".to_owned());
        }
        Some(format!("{sign}{hours:02}:{minutes:02}"))
    }
}
