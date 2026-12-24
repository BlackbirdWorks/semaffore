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
mod segments;
mod setfile;
mod spanattr;
mod streaming;

/// The newtype a segment member is read as: the tree reader takes only a string for it.
const MEMBER: &str = "$member";
/// The newtype name under which every scalar is a key of the tree reader.
const ANY_KEYS: &str = "$anyKeys";
/// The struct name of the context enrichment, whose map takes a null key in the tree reader.
const ENRICHMENT: &str = "$enrichment";

/// `apiVersion` and `kind` of a segments file as written, before any decoding (`headerOf`).
type Header = [Option<String>; 2];

pub use apikey::{ApiKey, constant_time_eq};
pub use bootstrap::{
    AdminKey, Auth, Bootstrap, CONFIG_SYNC_WAIT, ChecksumMode, ConfigSync, Credentials,
    CredentialsKind, DEFAULT_CONFIG_SYNC_MIN_INTERVAL, DefaultFlagSet, Evaluation,
    EvaluationEndpoints, Exporter, ExporterKind, ExporterRetry, FlagEntry, FlagSetSource, FlagSets,
    Listener, LogFormat, LogLevel, Logging, LruSettings, MIN_POLL_INTERVAL, Metrics, Normalize,
    Observability, OnExhausted, Ops, OverflowPolicy, Pipelining, Pprof, Protocol, RedisFlagFile,
    Retry, Role, Sampler, Secret, SegmentResolver, SegmentTuning, Segments, SelfSigned, Server,
    Shutdown, SpanAttributes, Startup, StoreRetry, StoreSentinel, StoreTls, Timeouts, Tls, Tracing,
    VERSION, ValkeyTimeouts, valid_name,
};
pub use connection::{
    ClientBlock, Connection, FileConnection, S3Connection, Serves, ValkeyConnection,
    semaphore_serves,
};
pub use date::{UtcTime, parse_current_date_time};
pub use error::{ConfigError, Location, ReadFault, YamlError};
pub use flags::{
    Experimentation, Flag, Flags, OnError, ProgressiveRollout, ProgressiveRolloutStep, Rule,
    ScheduledStep, UnknownKeys, Variations,
};
pub use ignored::{IgnoredKey, Unread};
pub use overrides::{DEFAULT_API_ADDRESS, Given, Overrides};
pub use scalar::{ByteSize, DelayOrZero, Duration, ScalarError};
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use setfile::{Entry, FlagSet, FlagSetDocument, SetFile};
pub use spanattr::{SpanHeaderError, check_header_name, check_span_header};
pub use streaming::{Collector, EventStream, InProcess, Streams};

/// The most bytes of a written name that is compared with the expected ones.
const COMPARED: usize = 64;

/// The one of `expected` that `written` is a typo of: the same but for case, or within two edits (and a third of the
/// length) with nothing but letters, `-` and `_`.
///
/// This is the only rule by which a name that no field knows is ever told: anything else may be a password or a key
/// written where a name belongs.
fn meant<'a>(written: &str, expected: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    if written.len() > COMPARED {
        return None;
    }
    let word = written
        .bytes()
        .all(|b| b.is_ascii_alphabetic() || b == b'-' || b == b'_');
    let lower = written.to_ascii_lowercase();
    expected
        .into_iter()
        .filter_map(|name| {
            if name.eq_ignore_ascii_case(written) {
                return Some((0, name));
            }
            let most = (lower.len().min(name.len()) / 3).min(2);
            let distance = strsim::damerau_levenshtein(&lower, &name.to_ascii_lowercase());
            (word && distance <= most).then_some((distance, name))
        })
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, name)| name)
}

/// The settings of the client libraries of semaphore (go-redis, the AWS SDK) as `client` may name them.
const CLIENT_SETTINGS: &[&str] = &[
    "addr",
    "addresses",
    "appId",
    "auth",
    "blockingPipeline",
    "clientName",
    "connMaxIdleTime",
    "connMaxLifetime",
    "connWriteTimeout",
    "contextTimeoutEnabled",
    "db",
    "dialTimeout",
    "disableCache",
    "disableIdentity",
    "disableRetry",
    "maxActiveConns",
    "maxIdleConns",
    "maxRetries",
    "maxRetryBackoff",
    "minIdleConns",
    "minRetryBackoff",
    "password",
    "pipelining",
    "poolFifo",
    "poolSize",
    "poolTimeout",
    "protocol",
    "readTimeout",
    "retryMaxAttempts",
    "retryMode",
    "secretAccessKey",
    "tlsConfig",
    "useDualStackEndpoint",
    "useFipsEndpoint",
    "usePathStyle",
    "username",
    "writeTimeout",
];

/// A key of a `client` block as it may be told: only when it is, or is a typo of, a setting a client library has. Any
/// other may be a secret.
fn client_key(key: &str) -> String {
    let key = shown_key(key);
    if meant(&key, CLIENT_SETTINGS.iter().copied()).is_some() {
        key
    } else {
        "(name not shown)".to_owned()
    }
}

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

/// A name the author of a document wrote, as it may be told: its first 64 characters, control characters left out.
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
        .collect()
}

/// An unknown or ignored key, as it may be told: up to its first `:`, and as [`shown_name`]. In a flow mapping,
/// `password:value` written without the blank is one key, which holds the value.
fn shown_key(key: &str) -> String {
    shown_name(key.split_once(':').map_or(key, |(before, _)| before))
}
