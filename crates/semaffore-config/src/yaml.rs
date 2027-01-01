//! The one YAML reader: every document kind is read with these options (`serde-saphyr`).

use serde::de::DeserializeOwned;
use serde_saphyr::budget::BudgetBreach;
use serde_saphyr::{Error, Options};

use crate::{ConfigError, Place, YamlError, YamlFault};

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
