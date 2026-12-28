//! YAML document model of semaffore: the bootstrap file, flag set files, flag files and segments files of
//! semaphore, read into typed structs. JSON and TOML forms are refused.

mod apikey;
mod bootstrap;
mod connection;
mod date;
mod error;
mod flags;
pub mod gojson;
mod ignored;
mod overrides;
pub mod rules;
mod scalar;
pub mod schema;
mod secretname;
mod segments;
mod setfile;
mod spanattr;
mod streaming;

/// The newtype a segment member is read as: the tree reader takes only a string for it.
const MEMBER: &str = "$member";
/// Stands for a required field of the bootstrap file that is not written, so that the rest of its mapping is read. A
/// fault that names it is not told.
// with a character that no name takes and nobody writes, so no text of a file reads as the stand-in
const UNWRITTEN: &str = "unwritten\u{b7}field";
/// The newtype name under which every scalar is a key of the tree reader.
const ANY_KEYS: &str = "$anyKeys";
/// The struct name of the context enrichment, whose map takes a null key in the tree reader.
const ENRICHMENT: &str = "$enrichment";

/// `apiVersion` and `kind` of a segments file as written, before any decoding (`headerOf`).
type Header = [Option<String>; 2];

pub use apikey::{ApiKey, constant_time_eq};
pub use bootstrap::{
    AdminKey, Auth, Bootstrap, BreakerSettings, CONFIG_SYNC_WAIT, Checked, ChecksumMode,
    ConcurrencySettings, ConfigSync, Credentials, CredentialsKind,
    DEFAULT_CONFIG_SYNC_MIN_INTERVAL, DefaultFlagSet, Evaluation, EvaluationEndpoints, Exporter,
    ExporterKind, ExporterRetry, FlagEntry, FlagSetSource, FlagSets, Listener, LogFormat, LogLevel,
    Logging, LruSettings, MIN_POLL_INTERVAL, Metrics, Normalize, Observability, OnExhausted, Ops,
    OverflowPolicy, Pipelining, Pprof, Protocol, RedisFlagFile, Retry, Role, Sampler, Secret,
    SegmentResolver, SegmentTuning, Segments, SelfSigned, Server, Shutdown, SpanAttributes,
    Startup, StoreRetry, StoreSentinel, StoreTls, Timeouts, Tls, Tracing, VERSION, ValkeyTimeouts,
    Written, valid_name,
};
pub use connection::{
    ClientBlock, Connection, FileConnection, S3Connection, Serves, ValkeyConnection,
    semaphore_serves,
};
pub use date::{UtcTime, parse_current_date_time};
pub use error::{ConfigError, Location, ReadFault, YamlError, YamlFault};
pub use flags::{
    Experimentation, Flag, FlagSpanAttributes, Flags, MAX_FAULTS, OnError, ProgressiveRollout,
    ProgressiveRolloutStep, Rule, ScheduledStep, UnknownKeys, Variations, WRITTEN_TWICE,
};
pub use ignored::{IgnoredKey, Unread};
pub use overrides::{DEFAULT_API_ADDRESS, Given, Overrides};
pub use scalar::{ByteSize, DelayOrZero, Duration, ScalarError};
pub use secretname::{looks_like_secret, shown_header_name, shown_key};
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use setfile::{Entry, FlagSet, FlagSetDocument, SetFile, SoundEntry, UnreadEntry, as_folder};
pub use spanattr::{SpanHeaderError, check_header_name, check_span_header};
pub use streaming::{Collector, InProcess, Streams, normal_origin};
use unicode_general_category::{GeneralCategory, get_general_category};
use yaml_serde::Value;

/// Refuse a JSON or TOML object key; only `.yaml` and `.yml` are read.
///
/// # Errors
/// [`ConfigError::NotSupported`] for any other extension.
pub fn require_yaml(key: &str) -> Result<(), ConfigError> {
    let extension = std::path::Path::new(key)
        .extension()
        .and_then(std::ffi::OsStr::to_str);
    if extension.is_some_and(|e| e.eq_ignore_ascii_case("yaml") || e.eq_ignore_ascii_case("yml")) {
        Ok(())
    } else {
        Err(ConfigError::NotSupported {
            key: format!("{key} (only YAML is read)"),
        })
    }
}

/// The most characters of a name from a document that are shown.
const SHOWN: usize = 64;

/// Text as a terminal may take it.
///
/// A control character, a format character (a direction mark, a zero width joiner) and a line or paragraph separator
/// are shown escaped. Every other character stays, a combining mark or a no-break space too, so that a name in any
/// script reads as written; quotes and backslashes stay, so text that is escaped already stays as it is.
///
/// ```
/// assert_eq!(semaffore_config::printable("a\u{202e}\nb"), "a\\u{202e}\\nb");
/// ```
#[must_use]
pub fn printable(text: &str) -> String {
    text.chars().flat_map(escaped).collect()
}

fn escaped(c: char) -> impl Iterator<Item = char> {
    let control = c.is_control().then(|| c.escape_debug());
    let unseen = matches!(
        get_general_category(c),
        GeneralCategory::Format
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
    )
    .then(|| c.escape_unicode());
    let plain = (control.is_none() && unseen.is_none()).then_some(c);
    plain
        .into_iter()
        .chain(control.into_iter().flatten())
        .chain(unseen.into_iter().flatten())
}

/// A name the author of a document wrote, as it may be told: its first 64 characters, control characters left out
/// and format characters and separators escaped, as [`printable`] writes them.
///
/// ```
/// assert_eq!(semaffore_config::shown_name("A\tB"), "AB");
/// assert_eq!(semaffore_config::shown_name(&"a".repeat(100)).len(), 64);
/// ```
#[must_use]
pub fn shown_name(name: &str) -> String {
    name.chars()
        .filter(|c| !c.is_control())
        .take(SHOWN)
        .flat_map(escaped)
        .collect()
}

/// A run of hex digits this long is taken for key material.
const HEX_RUN: usize = 16;

/// The name of a connection or an exporter as a text may tell it: a name the schema accepts ([`valid_name`]) is one the
/// owner chose and the relay uses as a key, so it is told whole; a refused one is told as [`shown_key`] allows.
fn shown_chosen(name: &str, position: Option<usize>) -> String {
    if valid_name(name) {
        name.to_owned()
    } else {
        shown_key(name, position)
    }
}

/// The names of the connections and exporters in the order the file writes them: one that is not told is named by its
/// place. No part of what a bootstrap file says: two files that differ only in the order are equal.
#[derive(Debug, Clone, Default)]
struct Names {
    connections: Vec<String>,
    exporters: Vec<String>,
}

impl PartialEq for Names {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Names {
    fn of(root: &Value) -> Self {
        let keys = |block: &str| {
            root.get(block)
                .and_then(Value::as_mapping)
                .into_iter()
                .flatten()
                .filter_map(|(name, _)| name.as_str().map(str::to_owned))
                .collect()
        };
        Self {
            connections: keys("connections"),
            exporters: keys("exporters"),
        }
    }

    fn connection(&self, name: &str) -> String {
        shown_chosen(name, place(&self.connections, name))
    }

    fn exporter(&self, name: &str) -> String {
        shown_chosen(name, place(&self.exporters, name))
    }
}

/// `text` with `name` replaced by `shown` where it stands as a name: not as a part of a longer word.
fn replace_name(text: &str, name: &str, shown: &str) -> String {
    let before = |c: char| matches!(c, '.' | '"' | ' ' | '(');
    let after = |c: char| matches!(c, '.' | '"' | ' ' | ':' | ',' | ')' | '[');
    let mut out = String::with_capacity(text.len());
    let mut done = 0;
    for (at, found) in text.match_indices(name) {
        let (head, tail) = text.split_at(at);
        if head.chars().next_back().is_none_or(before)
            && tail
                .strip_prefix(found)
                .is_some_and(|rest| rest.chars().next().is_none_or(after))
        {
            out.push_str(head.get(done..).unwrap_or_default());
            out.push_str(shown);
            done = at.saturating_add(found.len());
        }
    }
    out.push_str(text.get(done..).unwrap_or_default());
    out
}

fn place(names: &[String], name: &str) -> Option<usize> {
    let at = names.iter().position(|one| one == name)?;
    Some(at.saturating_add(1))
}

fn is_fixed(name: &str) -> bool {
    name.is_empty() || name == "<<" || name == UNWRITTEN
}

fn plain(name: &str, most: usize) -> bool {
    name.chars().count() <= most
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-".contains(c))
        && !name
            .split(|c: char| !c.is_ascii_hexdigit())
            .any(|run| run.len() >= HEX_RUN)
        && !has_uuid(name)
}

/// What stands for a name that is not told: `key 3 of the block (41 characters)`.
fn hidden(what: &str, position: Option<usize>, name: &str) -> String {
    let length = name.chars().count();
    position.map_or_else(
        || format!("a {what} ({length} characters)"),
        |at| format!("{what} {at} of the block ({length} characters)"),
    )
}

/// Whether `name` is already what [`hidden`] says of a key.
fn is_hidden(name: &str) -> bool {
    (name.starts_with("key ") || name.starts_with("a key ("))
        && name.ends_with(" characters)")
        && name.split([' ', '(', ')']).all(|word| {
            ["", "a", "key", "of", "the", "block", "characters"].contains(&word)
                || word.bytes().all(|b| b.is_ascii_digit())
        })
}

/// Whether 36 characters of `name` are five groups of 8, 4, 4, 4 and 12 hex digits joined by `-`.
fn has_uuid(name: &str) -> bool {
    name.as_bytes().windows(36).any(|window| {
        window.iter().enumerate().all(|(at, byte)| {
            if [8, 13, 18, 23].contains(&at) {
                *byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
    })
}
