//! The variations of a flag file read as `gopkg.in/yaml.v3` reads them. The reader of semaffore (`serde_norway`) hides the
//! tag and the quoting of a scalar, so the flag file is read a second time as events (`saphyr-parser`, which keeps
//! both) and each variation value is resolved here by the rules of the Go reader: one resolver for values and for keys,
//! fed with the tag, the style and the text of a scalar.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use saphyr_parser::{Event, Parser, ScalarStyle, Tag};
use serde_norway::{Mapping, Number, Value};

use crate::error::ConfigError;

/// The most nodes a flag file may expand to (aliases count each time), as the check of the Go reader limits its steps.
const MAX_NODES: usize = 1_000_000;
/// The deepest nesting, as the Go reader limits it.
const MAX_DEPTH: usize = 200;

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
/// [`ConfigError::Invalid`] for a value the Go reader refuses, [`ConfigError::Yaml`] is never returned here: a text the
/// first pass read is read again.
pub(super) fn overlays(text: &str) -> Result<Overlays, ConfigError> {
    let refuse = |reason: &'static str| ConfigError::invalid("variations", reason);
    let root = parse(text).map_err(refuse)?;
    let Some(Node::Map(flags, _)) = root else {
        return Ok(Overlays::new());
    };
    let mut out = Overlays::new();
    for (key, flag) in &flags {
        let (Node::Scalar(key), Node::Map(entries, _)) = (key, flag) else {
            continue;
        };
        let mut overlay = Overlay::default();
        for (name, value) in entries {
            let Node::Scalar(name) = name else {
                continue;
            };
            match name.text.as_str() {
                "variations" => overlay.variations = variations(value).map_err(refuse)?,
                "scheduledRollout" => {
                    if let Node::Seq(steps, _) = value {
                        for step in steps {
                            overlay.steps.push(step_variations(step).map_err(refuse)?);
                        }
                    }
                }
                _ => {}
            }
        }
        out.insert(key.text.clone(), overlay);
    }
    Ok(out)
}

fn step_variations(step: &Node) -> Result<BTreeMap<String, Value>, &'static str> {
    let Node::Map(entries, _) = step else {
        return Ok(BTreeMap::new());
    };
    for (name, value) in entries {
        if matches!(name, Node::Scalar(s) if s.text == "variations") {
            return variations(value);
        }
    }
    Ok(BTreeMap::new())
}

fn variations(node: &Node) -> Result<BTreeMap<String, Value>, &'static str> {
    let Node::Map(entries, _) = node else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for (name, value) in entries {
        let Node::Scalar(name) = name else {
            continue;
        };
        out.insert(name.text.clone(), to_value(value, true, 0)?);
    }
    Ok(out)
}

#[derive(Debug, Clone)]
struct Scalar {
    text: String,
    style: ScalarStyle,
    /// The tag as `yaml.v3` keeps it: `!!str` for a tag of the core schema, `!custom`, or none.
    tag: Option<String>,
}

#[derive(Debug, Clone)]
enum Node {
    Scalar(Scalar),
    Seq(Vec<Self>, Option<String>),
    Map(Vec<(Self, Self)>, Option<String>),
}

fn tag_text(tag: &Tag) -> String {
    if tag.handle == "tag:yaml.org,2002:" {
        return format!("!!{}", tag.suffix);
    }
    if let Some(core) = tag.suffix.strip_prefix("tag:yaml.org,2002:") {
        return format!("!!{core}");
    }
    format!("{}{}", tag.handle, tag.suffix)
}

enum Open {
    Seq(Vec<Node>, usize, Option<String>),
    /// The pairs so far, the anchor, and a key that waits for its value.
    Map(Vec<(Node, Node)>, usize, Option<Node>, Option<String>),
}

/// The first document of `text` as a tree; an alias is replaced by a copy of what it names.
fn parse(text: &str) -> Result<Option<Node>, &'static str> {
    let mut parser = Parser::new_from_str(text).keep_tags(true);
    let mut anchors: BTreeMap<usize, Node> = BTreeMap::new();
    let mut stack: Vec<Open> = Vec::new();
    let mut root: Option<Node> = None;
    let mut nodes = 0usize;
    while let Some(event) = parser.next_event() {
        let Ok((event, _)) = event else {
            return Err("the file is not valid YAML");
        };
        nodes = nodes.saturating_add(1);
        if nodes > MAX_NODES || stack.len() > MAX_DEPTH {
            return Err("the document is too deep or too large");
        }
        let done = match event {
            Event::Scalar(text, style, anchor, tag) => {
                let node = Node::Scalar(Scalar {
                    text: text.into_owned(),
                    style,
                    tag: tag.as_deref().map(tag_text),
                });
                Some((node, anchor))
            }
            Event::Alias(id) => {
                let named = anchors.get(&id).ok_or("an alias names no anchor")?;
                nodes = nodes.saturating_add(size(named));
                Some((named.clone(), 0))
            }
            Event::SequenceStart(anchor, tag) => {
                stack.push(Open::Seq(Vec::new(), anchor, tag.as_deref().map(tag_text)));
                None
            }
            Event::MappingStart(anchor, tag) => {
                stack.push(Open::Map(
                    Vec::new(),
                    anchor,
                    None,
                    tag.as_deref().map(tag_text),
                ));
                None
            }
            Event::SequenceEnd | Event::MappingEnd => match stack.pop() {
                Some(Open::Seq(items, anchor, tag)) => Some((Node::Seq(items, tag), anchor)),
                Some(Open::Map(pairs, anchor, _, tag)) => Some((Node::Map(pairs, tag), anchor)),
                None => return Err("the file is not valid YAML"),
            },
            Event::DocumentEnd => break,
            Event::Nothing | Event::StreamStart | Event::StreamEnd | Event::DocumentStart(_) => {
                None
            }
        };
        let Some((node, anchor)) = done else {
            continue;
        };
        if anchor != 0 {
            anchors.insert(anchor, node.clone());
        }
        match stack.last_mut() {
            None => root = Some(node),
            Some(Open::Seq(items, _, _)) => items.push(node),
            Some(Open::Map(pairs, _, pending, _)) => match pending.take() {
                Some(key) => pairs.push((key, node)),
                None => *pending = Some(node),
            },
        }
    }
    Ok(root)
}

fn size(node: &Node) -> usize {
    match node {
        Node::Scalar(_) => 1,
        Node::Seq(items, _) => items.iter().fold(1, |n, item| n.saturating_add(size(item))),
        Node::Map(pairs, _) => pairs.iter().fold(1, |n, (k, v)| {
            n.saturating_add(size(k)).saturating_add(size(v))
        }),
    }
}

/// What a scalar resolves to.
#[derive(Debug, PartialEq)]
enum Resolved {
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
struct Stamp(String);

/// The tag of a scalar as `yaml.v3` keeps it in the node: the tag written, else `!!str` for a quoted or block scalar,
/// else what its text resolves to.
fn node_tag(scalar: &Scalar) -> String {
    match scalar.tag.as_deref() {
        Some(tag) if tag != "!" => tag.to_owned(),
        _ if scalar.style != ScalarStyle::Plain => "!!str".to_owned(),
        _ => resolve("", &scalar.text).map_or_else(|()| "!!str".to_owned(), |(tag, _)| tag),
    }
}

/// The value of a scalar: a string for a tag `!!str`, a quoted or block scalar without a tag, else `resolve`.
fn scalar_value(scalar: &Scalar) -> Result<Resolved, ()> {
    let tag = node_tag(scalar);
    let indicated = tag == "!!str";
    if indicated {
        return Ok(Resolved::Str(scalar.text.clone()));
    }
    resolve(&tag, &scalar.text).map(|(_, resolved)| resolved)
}

fn is_resolvable(tag: &str) -> bool {
    matches!(
        tag,
        "" | "!!str" | "!!bool" | "!!int" | "!!float" | "!!null" | "!!timestamp"
    )
}

/// `resolve` of yaml.v3: the tag the text resolves to and its value; an error where yaml.v3 fails to decode.
fn resolve(tag: &str, text: &str) -> Result<(String, Resolved), ()> {
    if !is_resolvable(tag) {
        return Ok((tag.to_owned(), Resolved::Str(text.to_owned())));
    }
    let (rtag, value) = resolve_text(tag, text);
    match (tag, rtag) {
        ("" | "!!str", _) => Ok((rtag.to_owned(), value)),
        (want, got) if want == got => Ok((rtag.to_owned(), value)),
        ("!!float", "!!int") => match value {
            Resolved::Int(n) => Ok(("!!float".to_owned(), Resolved::Float(float_of(n)))),
            _ => Err(()),
        },
        _ => Err(()),
    }
}

/// `float64(n)`: the nearest float, ties to even, which the decimal parse gives too.
fn float_of(n: i64) -> f64 {
    n.to_string().parse().unwrap_or(f64::NAN)
}

fn resolve_text(tag: &str, text: &str) -> (&'static str, Resolved) {
    let first = text.as_bytes().first().copied();
    let hint = match first {
        None => b'N',
        Some(b'+' | b'-') => b'S',
        Some(b'0'..=b'9') => b'D',
        Some(b'y' | b'Y' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'o' | b'O' | b'~') => b'M',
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

fn resolve_map(text: &str) -> Option<(&'static str, Resolved)> {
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

fn resolve_number(tag: &str, text: &str) -> Option<(&'static str, Resolved)> {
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

enum Int {
    Fits(i64),
    Unsigned(u64),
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
    u64::try_from(magnitude).ok().map(Int::Unsigned)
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

/// `to_value` converts what the decoder of yaml.v3 gives for a node of a variation, after the check of the Go reader:
/// a tag outside the core scalars, a key that is not a string, a duplicate key, NaN and infinity are refused; a
/// timestamp is refused as a whole value and served as RFC 3339 text inside a list or a map.
fn to_value(node: &Node, top: bool, depth: usize) -> Result<Value, &'static str> {
    if depth > MAX_DEPTH {
        return Err("the document is too deep or too large");
    }
    match node {
        Node::Seq(_, Some(tag)) | Node::Map(_, Some(tag)) if tag == "!!null" => Ok(Value::Null),
        Node::Scalar(scalar) => scalar_to_value(scalar, top),
        Node::Seq(items, _) => items
            .iter()
            .map(|item| to_value(item, false, depth.saturating_add(1)))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Sequence),
        Node::Map(pairs, _) => {
            let mut out = Mapping::new();
            let mut merged: Vec<(String, Value)> = Vec::new();
            for (key, value) in pairs {
                let Node::Scalar(key) = key else {
                    return Err("a key of a variation is not a string");
                };
                let tag = node_tag(key);
                if tag == "!!merge"
                    || (key.tag.is_none() && key.style == ScalarStyle::Plain && key.text == "<<")
                {
                    merge_into(&mut merged, value, depth)?;
                    continue;
                }
                if tag != "!!str" {
                    return Err("a key of a variation is not a string");
                }
                let name = Value::String(key.text.clone());
                if out.contains_key(&name) {
                    return Err("a key of a variation is repeated");
                }
                out.insert(name, to_value(value, false, depth.saturating_add(1))?);
            }
            for (name, value) in merged {
                let name = Value::String(name);
                if !out.contains_key(&name) {
                    out.insert(name, value);
                }
            }
            Ok(Value::Mapping(out))
        }
    }
}

fn merge_into(
    merged: &mut Vec<(String, Value)>,
    node: &Node,
    depth: usize,
) -> Result<(), &'static str> {
    match node {
        Node::Map(..) => {
            let Value::Mapping(map) = to_value(node, false, depth.saturating_add(1))? else {
                return Err("a merge key needs a mapping");
            };
            for (key, value) in map {
                if let Value::String(key) = key
                    && !merged.iter().any(|(held, _)| *held == key)
                {
                    merged.push((key, value));
                }
            }
            Ok(())
        }
        Node::Seq(items, _) => items
            .iter()
            .try_for_each(|item| merge_into(merged, item, depth.saturating_add(1))),
        Node::Scalar(_) => Err("a merge key needs a mapping"),
    }
}

fn scalar_to_value(scalar: &Scalar, top: bool) -> Result<Value, &'static str> {
    let tag = node_tag(scalar);
    if !matches!(
        tag.as_str(),
        "!!str" | "!!bool" | "!!timestamp" | "!!int" | "!!null" | "!!float"
    ) {
        return Err("a variation has a type that is not a flag value");
    }
    let resolved = scalar_value(scalar).map_err(|()| "a variation does not fit its tag")?;
    Ok(match resolved {
        Resolved::Null => Value::Null,
        Resolved::Bool(b) => Value::Bool(b),
        Resolved::Int(n) => Value::Number(Number::from(n)),
        Resolved::Unsigned(_) if top => return Err("a variation is an unsigned integer"),
        Resolved::Unsigned(n) => Value::Number(Number::from(n)),
        Resolved::Float(f) => float_value(f),
        Resolved::Time(_) if top => return Err("a variation is a timestamp"),
        Resolved::Str(text) | Resolved::Time(Stamp(text)) => Value::String(text),
        Resolved::Merge => Value::String(scalar.text.clone()),
    })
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

/// `parseTimestamp` of yaml.v3 and the JSON text of the `time.Time` it gives.
fn parse_timestamp(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let lead = b.iter().take_while(|c| c.is_ascii_digit()).count();
    if lead != 4 || lead == b.len() || b.get(4) != Some(&b'-') {
        return None;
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

    fn timestamp(&mut self) -> Option<String> {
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
                self.bump();
                let clock = self.clock()?;
                self.peek().is_none().then_some(())?;
                write!(text, "T{clock}Z").ok()?;
            }
            Some(_) => return None,
        }
        Some(text)
    }

    /// `hh:mm:ss` and the fraction without its trailing zeros, as `RFC3339Nano` writes it.
    fn clock(&mut self) -> Option<String> {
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

    fn zone(&mut self) -> Option<String> {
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
