//! The one YAML reader: every document kind is read with these options (`serde-saphyr`).

use std::collections::HashSet;
use std::fmt;

use serde::de::{DeserializeOwned, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_saphyr::budget::BudgetBreach;
use serde_saphyr::{Error, Options};

use crate::unknown::MAX_UNKNOWN_PATH_BYTES;
use crate::{ConfigError, Place, Told, UnknownKeys, YamlError, YamlFault};

/// The most parser events of one document: a flag file of 100,000 flags has about 5 million.
const MAX_EVENTS: usize = 20_000_000;
/// The most mappings, sequences and scalars of one document.
const MAX_NODES: usize = 10_000_000;
/// The deepest nesting of mappings and sequences; the reader recurses once for each level.
const MAX_DEPTH: usize = 64;
/// The most aliases (`*name`) of one document: one merge key for each of 100,000 flags and room beside.
const MAX_ALIASES: usize = 200_000;
/// The most events that aliases may replay.
const MAX_REPLAYED_EVENTS: usize = 2_000_000;
/// The most events that anchors may hold for their aliases.
const MAX_ANCHORED_EVENTS: usize = 100_000;

fn options() -> Options {
    serde_saphyr::options! {
        // the booleans and the octal numbers of the Go relay
        strict_booleans: true,
        legacy_octal_numbers: true,
        // an error never prints a line of the source: a line can hold a credential
        with_snippet: false,
        // a free-form value holds `.inf` and `.nan` as null, which is what JSON makes of them
        non_finite_float_policy: serde_saphyr::NonFiniteFloatPolicy::PassThrough,
        alias_limits: serde_saphyr::alias_limits! {
            max_total_replayed_events: MAX_REPLAYED_EVENTS,
        },
        budget: serde_saphyr::budget! {
            max_events: MAX_EVENTS,
            max_nodes: MAX_NODES,
            max_depth: MAX_DEPTH,
            flow_nesting_limit: MAX_DEPTH,
            max_aliases: MAX_ALIASES,
            max_merge_keys: MAX_ALIASES,
            max_recorded_anchor_events: MAX_ANCHORED_EVENTS,
            // many flags that merge one shared block are a normal file; the replay limit bounds what aliases cost
            enforce_alias_anchor_ratio: false,
        },
    }
}

/// Read one YAML document into `T`. A text without a document reads as a null.
///
/// Scalars resolve as YAML 1.2 with the booleans `true` and `false` only and a leading zero as octal. One document
/// is read: a second one is refused. The text may hold 20,000,000 parser events, 10,000,000 nodes, 64 MiB of
/// scalar text, 64 levels of nesting, 200,000 aliases, 100,000
/// anchored events and 2,000,000 events replayed by aliases. The typed value is what stays in memory.
///
/// # Errors
/// [`ConfigError::Yaml`] for a text that does not read as `T`, with the line and column and never a value of the
/// document.
///
/// # Examples
///
/// ```
/// let numbers: Vec<u32> = semaffore_config::yaml::from_str("[010, 2]")?;
/// assert_eq!(numbers, [8, 2]);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
pub fn from_str<T: DeserializeOwned>(text: &str) -> Result<T, ConfigError> {
    serde_saphyr::from_str_with_options(text, options())
        .map_err(|error| ConfigError::Yaml(refusal(&error)))
}

/// [`from_str`], and the keys that no field of `T` takes, each told by the path to its mapping and never by its name.
pub(crate) fn from_str_noting<T: DeserializeOwned>(
    text: &str,
) -> Result<(T, UnknownKeys), ConfigError> {
    let mut unknown = UnknownKeys::default();
    let read = serde_saphyr::with_deserializer_from_str_with_options(text, options(), |reader| {
        serde_ignored::deserialize(reader, |path| unknown.note(|| unknown_path(&path)))
    })
    .map_err(|error| ConfigError::Yaml(refusal(&error)))?;
    Ok((read, unknown))
}

/// The line where a value starts.
pub(crate) fn line_of<T>(value: &serde_saphyr::Spanned<T>) -> Option<usize> {
    let line = usize::try_from(value.referenced.line()).ok();
    line.filter(|line| *line > 0)
}

/// [`from_str_noting`] for a text that is JSON this reader takes whole, read with `serde_json` and under its nesting
/// limit: no name is written twice in an object and every value has the type of its field. `None` leaves the text to
/// the YAML reader, which refuses a repeated name and takes a number or boolean as the text of a text field.
pub(crate) fn from_json_noting<T: DeserializeOwned>(text: &str) -> Option<(T, UnknownKeys)> {
    serde_json::from_str::<UniqueNames>(text).ok()?;
    let mut unknown = UnknownKeys::default();
    let mut reader = serde_json::Deserializer::from_str(text);
    let read = serde_ignored::deserialize(&mut reader, |path| {
        unknown.note(|| unknown_path(&path));
    })
    .ok()?;
    Some((read, unknown))
}

/// A value in which no object writes a name twice; nothing of it is kept. A map of `serde_json` would keep the last
/// of two equal names without a word.
struct UniqueNames;

impl<'de> Deserialize<'de> for UniqueNames {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for UniqueNames {
    type Value = Self;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a value with each name written once")
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Self, A::Error> {
        while items.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self, A::Error> {
        let mut names = HashSet::new();
        while let Some(name) = entries.next_key::<std::borrow::Cow<'de, str>>()? {
            if !names.insert(name) {
                return Err(A::Error::custom("a name is written twice"));
            }
            entries.next_value::<Self>()?;
        }
        Ok(self)
    }
}

/// `segments[0].<name not shown>`: the key itself can be a credential written in the wrong place.
fn unknown_path(path: &serde_ignored::Path<'_>) -> String {
    let serde_ignored::Path::Map { parent, .. } = path else {
        return Told::at(Place::Unknown).to_string();
    };
    let mut text = capped(&path_text(parent));
    if !text.is_empty() {
        text.push('.');
    }
    text + &Told::at(Place::Unknown).to_string()
}

fn path_text(path: &serde_ignored::Path<'_>) -> String {
    match path {
        serde_ignored::Path::Root => String::new(),
        serde_ignored::Path::Seq { parent, index } => format!("{}[{index}]", path_text(parent)),
        serde_ignored::Path::Map { parent, key } => {
            let above = path_text(parent);
            let dot = if above.is_empty() { "" } else { "." };
            format!("{above}{dot}{key}")
        }
        serde_ignored::Path::Some { parent }
        | serde_ignored::Path::NewtypeStruct { parent }
        | serde_ignored::Path::NewtypeVariant { parent } => path_text(parent),
    }
}

/// At most 128 bytes, control characters as spaces.
fn capped(path: &str) -> String {
    let mut text = String::new();
    for c in path.chars().map(|c| if c.is_control() { ' ' } else { c }) {
        if text.len().saturating_add(c.len_utf8()) > MAX_UNKNOWN_PATH_BYTES {
            break;
        }
        text.push(c);
    }
    text
}

/// The library's error in words of our own: its messages quote the document.
fn refusal(error: &Error) -> YamlError {
    let at = error
        .location()
        .map(|at| (count(at.line()), count(at.column())));
    let (message, fault) = told(error);
    YamlError::new(&message, at).of(fault)
}

fn count(number: u64) -> usize {
    usize::try_from(number).unwrap_or(usize::MAX)
}

fn told(error: &Error) -> (String, YamlFault) {
    match error {
        Error::SerdeUnknownField { .. } => fixed("unknown field", YamlFault::UnknownField),
        Error::SerdeMissingField { field, .. } => {
            (format!("missing field `{field}`"), YamlFault::WrongType)
        }
        Error::SerdeInvalidType { expected, .. } | Error::SerdeInvalidValue { expected, .. } => (
            format!("invalid value, expected {expected}"),
            YamlFault::WrongType,
        ),
        Error::SerdeUnknownVariant { expected, .. } => (
            format!("invalid value, expected one of {}", expected.join(", ")),
            YamlFault::WrongType,
        ),
        // our own `Deserialize` texts arrive here; the ones that quote are cut as for every reader
        Error::Message { msg, .. } => (
            YamlError::without_value(msg, Place::default()),
            YamlFault::WrongType,
        ),
        // an error met while an alias is replayed wraps the one that tells what it was
        Error::AliasError { error, .. } => told(error),
        other => unread(other),
    }
}

/// The faults of the text itself and of its bounds.
fn unread(error: &Error) -> (String, YamlFault) {
    match error {
        Error::Budget { breach, .. } => fixed(bound(breach), YamlFault::Syntax),
        // the parser's own bound on flow collections, which it meets before the budget sees them
        Error::ExternalMessage { msg, .. } if msg == "recursion limit exceeded" => {
            fixed("nested too deeply", YamlFault::Syntax)
        }
        Error::AliasReplayLimitExceeded { .. }
        | Error::AliasExpansionLimitExceeded { .. }
        | Error::AliasReplayStackDepthExceeded { .. }
        | Error::AliasReplayCounterOverflow { .. } => fixed("too many aliases", YamlFault::Syntax),
        Error::DuplicateMappingKey { .. } => fixed("a key is written twice", YamlFault::Syntax),
        Error::MultipleDocuments { .. } => fixed("more than one document", YamlFault::Syntax),
        Error::NullIntoString { .. }
        | Error::InvalidBooleanStrict { .. }
        | Error::Unexpected { .. }
        | Error::InvalidScalar { .. } => fixed("invalid value", YamlFault::WrongType),
        _ => fixed("the text does not read as YAML", YamlFault::Syntax),
    }
}

const fn bound(breach: &BudgetBreach) -> &'static str {
    match breach {
        BudgetBreach::Depth { .. } => "nested too deeply",
        BudgetBreach::Aliases { .. }
        | BudgetBreach::Anchors { .. }
        | BudgetBreach::MergeKeys { .. }
        | BudgetBreach::RecordedAnchorEvents { .. } => "too many aliases",
        _ => "the document is too large",
    }
}

fn fixed(message: &str, fault: YamlFault) -> (String, YamlFault) {
    (message.to_owned(), fault)
}
