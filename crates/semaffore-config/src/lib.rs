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
mod segments;
mod setfile;
mod spanattr;
mod streaming;
mod told;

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
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use setfile::{Entry, FlagSet, FlagSetDocument, SetFile, SoundEntry, UnreadEntry, as_folder};
pub use spanattr::{SpanHeaderError, check_header_name, check_span_header};
pub use streaming::{Collector, InProcess, Streams, normal_origin};
pub use told::{Name, Place, Told};
use unicode_general_category::{GeneralCategory, get_general_category};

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

/// Where the file writes its names: one that is not told is named by its line. No part of what a bootstrap file
/// says: two files that differ only in where a name stands are equal.
#[derive(Clone, Default)]
struct Names {
    /// The keys of the `connections` block, in the order of the file.
    connections: Vec<(String, Place)>,
    /// The keys of the `exporters` block, in the order of the file.
    exporters: Vec<(String, Place)>,
    /// The values that name a connection, and the `name` of a flag set file, with their places: by key path.
    references: std::collections::BTreeMap<String, (String, Place)>,
    /// The keys of each `client` block, by connection.
    clients: std::collections::BTreeMap<String, Vec<(String, Place)>>,
}

/// It holds names as written, so it shows none.
impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Names")
    }
}

impl PartialEq for Names {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Names {
    fn place_in(block: &[(String, Place)], name: &str) -> Place {
        let declared = block.iter().find(|(one, _)| one == name);
        declared.map_or_default(|(_, place)| *place)
    }

    /// Where the value `name` at the key path `path` stands. A list that was read without some of its elements has the
    /// later ones at a lower index, so the first one further down that writes the name stands for it.
    fn value_place(&self, path: &str, name: &str) -> Place {
        let written = |(text, _): &&(String, Place)| text == name;
        let (list, rest) = path.split_once('[').unwrap_or((path, ""));
        let (index, key) = rest.split_once(']').unwrap_or_default();
        let index: usize = index.parse().unwrap_or_default();
        let later = || {
            (index..self.references.len())
                .filter_map(|at| self.references.get(&format!("{list}[{at}]{key}")))
                .find(written)
        };
        let exact = self.references.get(path).filter(written);
        exact.or_else(later).map_or_default(|(_, place)| *place)
    }

    /// The connection that the value at `path` names: by its declaration if there is one, so that a reference and its
    /// block are told alike, else by where this value stands.
    fn reference<'a>(&self, path: &str, name: &'a str) -> Told<'a> {
        let declared = self.connections.iter().any(|(one, _)| one == name);
        if declared {
            self.connection(name)
        } else {
            Told::chosen(name, self.value_place(path, name))
        }
    }

    fn connection<'a>(&self, name: &'a str) -> Told<'a> {
        Told::chosen(name, Self::place_in(&self.connections, name))
    }

    fn exporter<'a>(&self, name: &'a str) -> Told<'a> {
        Told::chosen(name, Self::place_in(&self.exporters, name))
    }
}
