//! Plain scalars of a variation as semaphore's YAML reader (`gopkg.in/yaml.v3`) resolves them. The reader of
//! semaffore (`serde_norway`) is YAML 1.2 shaped and keeps `1_000`, `010` and timestamps as text; yaml.v3 reads them as
//! numbers or as a timestamp, which a variation does not accept. A second pass over the text finds the plain scalars
//! (a quoted scalar is never resolved) and applies the resolution of yaml.v3 to them.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;

use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_norway::{Mapping, Number, Value};

use crate::error::ConfigError;

/// The variations of one flag as the second pass read them.
#[derive(Debug, Default)]
pub(super) struct Overlay {
    pub(super) variations: BTreeMap<String, Value>,
    pub(super) steps: Vec<BTreeMap<String, Value>>,
}

pub(super) type Overlays = BTreeMap<String, Overlay>;

/// Read the variations of every flag of `text`; the first pass only reads their names.
///
/// # Errors
/// [`ConfigError::Invalid`] for a timestamp or an unsigned integer, [`ConfigError::Yaml`] for a value that is not one.
pub(super) fn overlays(text: &str) -> Result<Overlays, ConfigError> {
    let refused = Cell::new(false);
    let ctx = Ctx {
        text,
        refused: &refused,
    };
    let read = Root(ctx).deserialize(serde_norway::Deserializer::from_str(text));
    if refused.get() {
        return Err(ConfigError::invalid(
            "variations",
            "a variation is a timestamp or an unsigned integer, which is not a flag value",
        ));
    }
    Ok(read?)
}

#[derive(Clone, Copy)]
struct Ctx<'a> {
    text: &'a str,
    refused: &'a Cell<bool>,
}

struct Root<'a>(Ctx<'a>);
struct FlagSeed<'a>(Ctx<'a>);
struct VariationsSeed<'a>(Ctx<'a>);
struct StepsSeed<'a>(Ctx<'a>);
struct ValueSeed<'a>(Ctx<'a>);

impl<'de> DeserializeSeed<'de> for Root<'_> {
    type Value = Overlays;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Overlays, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Root<'_> {
    type Value = Overlays;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a flag file")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Overlays, A::Error> {
        let mut out = Overlays::new();
        while let Some(key) = map.next_key::<String>()? {
            out.insert(key, map.next_value_seed(FlagSeed(self.0))?);
        }
        Ok(out)
    }
}

impl<'de> DeserializeSeed<'de> for FlagSeed<'_> {
    type Value = Overlay;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Overlay, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for FlagSeed<'_> {
    type Value = Overlay;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a flag")
    }
    fn visit_unit<E>(self) -> Result<Overlay, E> {
        Ok(Overlay::default())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Overlay, A::Error> {
        let mut out = Overlay::default();
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "variations" => out.variations = map.next_value_seed(VariationsSeed(self.0))?,
                "scheduledRollout" => out.steps = map.next_value_seed(StepsSeed(self.0))?,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(out)
    }
}

impl<'de> DeserializeSeed<'de> for VariationsSeed<'_> {
    type Value = BTreeMap<String, Value>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for VariationsSeed<'_> {
    type Value = BTreeMap<String, Value>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("variations")
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(BTreeMap::new())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut out = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            out.insert(key, map.next_value_seed(ValueSeed(self.0))?);
        }
        Ok(out)
    }
}

impl<'de> DeserializeSeed<'de> for StepsSeed<'_> {
    type Value = Vec<BTreeMap<String, Value>>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for StepsSeed<'_> {
    type Value = Vec<BTreeMap<String, Value>>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("scheduled steps")
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut out = Vec::new();
        while let Some(step) = seq.next_element_seed(StepSeed(self.0))? {
            out.push(step);
        }
        Ok(out)
    }
}

struct StepSeed<'a>(Ctx<'a>);

impl<'de> DeserializeSeed<'de> for StepSeed<'_> {
    type Value = BTreeMap<String, Value>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for StepSeed<'_> {
    type Value = BTreeMap<String, Value>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a scheduled step")
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(BTreeMap::new())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut out = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            if key == "variations" {
                out = map.next_value_seed(VariationsSeed(self.0))?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(out)
    }
}

impl<'de> DeserializeSeed<'de> for ValueSeed<'_> {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ValueSeed<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a variation value")
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Number(Number::from(v)))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        if i64::try_from(v).is_err() {
            self.0.refused.set(true);
        }
        Ok(Value::Number(Number::from(v)))
    }
    fn visit_u128<E>(self, v: u128) -> Result<Value, E> {
        Ok(big_integer(&v.to_string()))
    }
    fn visit_i128<E>(self, v: i128) -> Result<Value, E> {
        Ok(big_integer(&v.to_string()))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Value::Number(Number::from(v)))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }
    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Value, E> {
        if !is_plain(self.0.text, v) {
            return Ok(Value::String(v.to_owned()));
        }
        Ok(match resolve(v) {
            Resolved::Keep => Value::String(v.to_owned()),
            Resolved::Value(value) => value,
            Resolved::Refuse => {
                self.0.refused.set(true);
                Value::String(v.to_owned())
            }
        })
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut out = Vec::new();
        while let Some(item) = seq.next_element_seed(ValueSeed(self.0))? {
            out.push(item);
        }
        Ok(Value::Sequence(out))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Mapping::new();
        while let Some(key) = map.next_key_seed(ValueSeed(self.0))? {
            out.insert(key, map.next_value_seed(ValueSeed(self.0))?);
        }
        Ok(Value::Mapping(out))
    }
}

/// An integer beyond 64 bits is a float for yaml.v3.
fn big_integer(digits: &str) -> Value {
    digits.parse::<f64>().map_or_else(
        |_| Value::String(digits.to_owned()),
        |f| Value::Number(Number::from(f)),
    )
}

/// The reader lends a slice of the input for a scalar that is written as it is read; a quoted one starts after its
/// quote. Anything that is not such a slice (an escape, a block scalar, a folded line) is text and never resolved.
fn is_plain(text: &str, scalar: &str) -> bool {
    let Some(start) = scalar.as_ptr().addr().checked_sub(text.as_ptr().addr()) else {
        return false;
    };
    if start.saturating_add(scalar.len()) > text.len() {
        return false;
    }
    start
        .checked_sub(1)
        .and_then(|before| text.as_bytes().get(before))
        .is_none_or(|b| !matches!(b, b'"' | b'\''))
}

enum Resolved {
    Keep,
    Value(Value),
    Refuse,
}

/// `resolve` of yaml.v3 for a plain scalar that starts with a digit or a sign.
fn resolve(scalar: &str) -> Resolved {
    if !scalar
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_digit() || b == b'+' || b == b'-')
    {
        return Resolved::Keep;
    }
    if is_timestamp(scalar) {
        return Resolved::Refuse;
    }
    let plain: String = scalar.chars().filter(|c| *c != '_').collect();
    match parse_int(&plain) {
        Some(Int::Fits(n)) => return Resolved::Value(Value::Number(Number::from(n))),
        Some(Int::Unsigned) => return Resolved::Refuse,
        None => {}
    }
    if !is_yaml_float(&plain) {
        return Resolved::Keep;
    }
    match plain.parse::<f64>() {
        Ok(f) if f.is_finite() => Resolved::Value(float_value(f)),
        Ok(_) | Err(_) => Resolved::Keep,
    }
}

/// semaphore serves a float that has no fraction without one (`1000`); a whole float is kept as an integer so the
/// served text is the same.
fn float_value(f: f64) -> Value {
    let whole = (f.fract() == 0.0 && f.abs() < 9e15)
        .then(|| format!("{f}").parse::<i64>().ok())
        .flatten();
    whole.map_or_else(
        || Value::Number(Number::from(f)),
        |n| Value::Number(Number::from(n)),
    )
}

enum Int {
    Fits(i64),
    /// Between `i64::MAX` and `u64::MAX`: yaml.v3 reads an unsigned integer, which a variation does not accept.
    Unsigned,
}

/// `strconv.ParseInt(s, 0, 64)` and then `ParseUint(s, 0, 64)`.
fn parse_int(plain: &str) -> Option<Int> {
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
    u64::try_from(magnitude).ok().map(|_| Int::Unsigned)
}

/// `^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$`
fn is_yaml_float(s: &str) -> bool {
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

/// `parseTimestamp` of yaml.v3: four digits and a dash, then one of its four layouts.
fn is_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    let lead = b.iter().take_while(|c| c.is_ascii_digit()).count();
    if lead != 4 || lead == b.len() || b.get(4) != Some(&b'-') {
        return false;
    }
    let mut cur = Cursor { rest: b };
    cur.timestamp()
}

struct Cursor<'a> {
    rest: &'a [u8],
}

fn digit_value(n: u32, digit: u8) -> u32 {
    n.saturating_mul(10)
        .saturating_add(u32::from(digit.saturating_sub(b'0')))
}

impl Cursor<'_> {
    const fn peek(&self) -> Option<u8> {
        self.rest.first().copied()
    }

    fn bump(&mut self) {
        self.rest = self.rest.get(1..).unwrap_or_default();
    }

    fn eat(&mut self, c: u8) -> bool {
        let hit = self.peek() == Some(c);
        if hit {
            self.bump();
        }
        hit
    }

    /// One or two digits (Go `getnum` without a fixed width), within `lo..=hi`.
    fn num(&mut self, lo: u32, hi: u32) -> Option<u32> {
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

    fn fixed(&mut self, width: usize) -> Option<u32> {
        let (digits, rest) = self.rest.split_at_checked(width)?;
        if !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
        self.rest = rest;
        Some(digits.iter().fold(0, |n, d| digit_value(n, *d)))
    }

    fn timestamp(&mut self) -> bool {
        let Some(year) = self.fixed(4) else {
            return false;
        };
        if !self.eat(b'-') {
            return false;
        }
        let Some(month) = self.num(1, 12) else {
            return false;
        };
        if !self.eat(b'-') {
            return false;
        }
        let leap =
            year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
        let days = match month {
            2 if leap => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        if self.num(1, days).is_none() {
            return false;
        }
        match self.peek() {
            None => true,
            Some(b'T' | b't') => {
                self.bump();
                self.clock() && self.zone() && self.peek().is_none()
            }
            Some(b' ') => {
                self.bump();
                self.clock() && self.peek().is_none()
            }
            Some(_) => false,
        }
    }

    fn clock(&mut self) -> bool {
        if self.num(0, 23).is_none() || !self.eat(b':') {
            return false;
        }
        if self.num(0, 59).is_none() || !self.eat(b':') {
            return false;
        }
        if self.num(0, 59).is_none() {
            return false;
        }
        let fraction = matches!(self.peek(), Some(b'.' | b','))
            && self.rest.get(1).is_some_and(u8::is_ascii_digit);
        if fraction {
            self.bump();
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.bump();
            }
        }
        true
    }

    fn zone(&mut self) -> bool {
        if self.eat(b'Z') {
            return true;
        }
        if !(self.eat(b'+') || self.eat(b'-')) {
            return false;
        }
        let Some(hours) = self.fixed(2) else {
            return false;
        };
        self.eat(b':')
            && self
                .fixed(2)
                .is_some_and(|minutes| hours <= 24 && minutes <= 60)
    }
}
