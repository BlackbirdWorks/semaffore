//! YAML document model of semaffore: the bootstrap file, flag set files, flag files and segments files of
//! semaphore, read into typed structs. JSON and TOML forms are refused.

mod apikey;
mod bootstrap;
mod connection;
mod date;
mod error;
mod flags;
mod framed;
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
mod unknown;
mod weborigin;
pub mod yaml;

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
    Startup, StoreRetry, StoreSentinel, StoreTls, Swagger, Timeouts, Tls, Tracing, VERSION,
    ValkeyTimeouts, Written, is_dns_name, valid_name,
};
pub use connection::{
    ClientBlock, Connection, FileConnection, S3Connection, Serves, ValkeyConnection,
    semaphore_serves,
};
pub use date::{UtcTime, parse_current_date_time};
pub use error::{ConfigError, Location, YamlError, YamlFault};
pub use flags::{
    Experimentation, Flag, FlagSpanAttributes, Flags, Metadata, OnError, ProgressiveRollout,
    ProgressiveRolloutStep, Rule, ScheduledStep, Variations,
};
pub use framed::Framed;
pub use ignored::{IgnoredKey, Unread};
pub use overrides::{DEFAULT_API_ADDRESS, Given, Overrides};
pub use scalar::{ByteSize, DelayOrZero, Duration, ScalarError};
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use setfile::{Entry, FlagSet, FlagSetDocument, SetFile, as_folder};
pub use spanattr::{SpanHeaderError, check_header_name, check_span_header};
pub use streaming::{Collector, InProcess, Streams, normal_origin};
pub use told::{Name, Place, Told};
use unicode_general_category::{GeneralCategory, get_general_category};
pub use unknown::UnknownKeys;
pub use weborigin::{OriginError, PublicUrl, web_origin};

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

/// The most lines a check tells of one flag or document.
pub const MAX_FAULTS: usize = 20;
