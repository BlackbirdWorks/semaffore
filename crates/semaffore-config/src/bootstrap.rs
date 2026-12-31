//! The bootstrap file, `version: 2` (port of semaphore's `internal/relay/bootstrap`), restricted to the S3 and Valkey
//! use case. Keys that semaphore knows and semaffore does not implement are ignored and listed in
//! [`Bootstrap::ignored`]; one the relay cannot run without is refused.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::de::{MapAccess, Visitor};
use yaml_serde::Value;

use crate::connection::Connection;
use crate::ignored::{IgnoredKey, Unread};
use crate::scalar::Duration;
use crate::{ANY_KEYS, ConfigError, ENRICHMENT, shown_name};

mod connections;
mod exporters;
mod flag_sets;
mod load;
mod observability;
mod segments;
mod server;

pub use connections::{
    AdminKey, ChecksumMode, Credentials, CredentialsKind, Pipelining, RedisFlagFile, Retry, Secret,
    Startup, StoreRetry, StoreSentinel, StoreTls, Timeouts, ValkeyTimeouts,
};
use exporters::served_exporters;
pub use exporters::{Exporter, ExporterKind, ExporterRetry, OnExhausted, OverflowPolicy};
pub use flag_sets::{DefaultFlagSet, FlagEntry, FlagSetSource, FlagSets};
pub use load::Checked;
pub use observability::{
    LogFormat, LogLevel, Logging, Metrics, Observability, Sampler, SpanAttributes, Tracing,
};
pub use segments::{
    BreakerSettings, ConcurrencySettings, LruSettings, Normalize, SegmentResolver, SegmentTuning,
    Segments,
};
pub use server::{
    ConfigSync, EvaluationEndpoints, Listener, Ops, Pprof, Protocol, Role, SelfSigned, Server,
    Shutdown, Swagger, Tls, is_dns_name,
};

/// The only schema version of the bootstrap file.
pub const VERSION: i64 = 2;

/// The shortest `flagSets.pollInterval` and `server.configSync.minInterval` (`MinPollInterval`).
pub const MIN_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest a request waits for a check it asked for, and so the largest `server.configSync.minInterval`
/// (`configsync.Wait`).
pub const CONFIG_SYNC_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The default `server.configSync.minInterval` (`configsync.MinInterval`).
pub const DEFAULT_CONFIG_SYNC_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The exclusive upper bound of `flagSets.jitter` (`MaxJitterFraction`).
const MAX_JITTER: f64 = 1.0;

/// The `auth` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Auth {
    /// Admin keys.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub admin_keys: Vec<AdminKey>,
}

/// The `evaluation` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Evaluation {
    /// Merged into the context of every evaluation (user data by nature).
    #[serde(default, deserialize_with = "enrichment")]
    pub context_enrichment: BTreeMap<String, Value>,
    /// Added to the enrichment under the key `env`.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub environment: Option<String>,
    /// Keeps `semaphore_cacheable` out of the OFREP metadata.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub disable_semaphore_metadata: bool,
}

// a key that is written, whatever its value, `null` too
fn written<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    Unread::deserialize(deserializer).map(|Unread| true)
}

/// The bootstrap file.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Bootstrap {
    /// Connections by name.
    #[serde(default)]
    pub connections: BTreeMap<String, Connection>,
    /// The exporters of a kind with an adapter here, by name.
    #[serde(default, deserialize_with = "served_exporters")]
    pub exporters: BTreeMap<String, Exporter>,
    /// Directory for the optional disk cache.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub cache_dir: Option<String>,
    /// Bound of the start of everything that must come up.
    pub start_timeout: Option<Duration>,
    /// The default flag set.
    pub flags: Option<DefaultFlagSet>,
    /// Flag set sources.
    pub flag_sets: Option<FlagSets>,
    /// Segments settings.
    pub segments: Option<Segments>,
    /// Server.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub server: Server,
    /// Observability.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub observability: Observability,
    /// Evaluation.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub evaluation: Evaluation,
    /// Auth.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub auth: Auth,
    /// Ignored: nothing notifies.
    #[serde(default)]
    pub notifiers: Unread,
    /// Schema version, must be 2.
    pub version: i64,
    /// The keys of the file that this relay ignores, in the order the start log names them.
    #[serde(skip)]
    pub ignored: Vec<IgnoredKey>,
    /// The connections of a type with no adapter here, name to type.
    #[serde(skip)]
    pub unusable_connections: BTreeMap<String, String>,
    /// The settings that hold a URL as the file wrote them, for a reload to compare.
    #[serde(skip)]
    pub written: Written,
    #[serde(skip)]
    pub(crate) names: crate::Names,
}

/// The settings that hold a URL, as the file wrote them: semaphore compares that text in a reload, and the fields of
/// [`Bootstrap`] hold what the `url` library read.
///
/// # Examples
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let yaml = "
/// version: 2
/// connections:
///   control: {type: file, path: flags}
/// flagSets:
///   sources:
///     - {connection: control, prefix: flagsets/}
/// ";
/// let bootstrap = Bootstrap::from_yaml_with(yaml, &Overrides::default())?;
/// assert_eq!(bootstrap.written.connections, bootstrap.connections);
/// assert_eq!(bootstrap.written.public_url, None);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Written {
    /// `connections`.
    pub connections: BTreeMap<String, Connection>,
    /// `server.streams.allowedOrigins`.
    pub allowed_origins: Vec<String>,
    /// `server.streams.sse.publicUrl`.
    pub public_url: Option<String>,
}

// the URL settings are as written: they can hold a user name and a password
impl std::fmt::Debug for Written {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Written")
            .field("connections", &self.connections)
            .field("allowed_origins", &self.allowed_origins.len())
            .field("public_url", &self.public_url.is_some())
            .finish()
    }
}

/// A value of the bootstrap file that is only looked at for some of its keys: a key of any type is its text, as
/// `yaml.v3` gives it to a map with string keys.
#[derive(Debug)]
struct AnyKeys(Value);

impl<'de> Deserialize<'de> for AnyKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Looked;
        impl<'de> Visitor<'de> for Looked {
            type Value = AnyKeys;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a value")
            }
            fn visit_newtype_struct<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<AnyKeys, D::Error> {
                Value::deserialize(deserializer).map(AnyKeys)
            }
        }
        deserializer.deserialize_newtype_struct(ANY_KEYS, Looked)
    }
}

/// `evaluation.contextEnrichment`: a top-level key is any scalar, and an entry with a null key is checked and left out,
/// as `yaml.v3` leaves it out of a map with string keys.
fn enrichment<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Value>, D::Error> {
    struct Entries;
    impl<'de> Visitor<'de> for Entries {
        type Value = BTreeMap<String, Value>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some((name, value)) = map.next_entry::<String, Value>()? {
                out.insert(name, value);
            }
            Ok(out)
        }
    }
    deserializer.deserialize_struct(ENRICHMENT, &[], Entries)
}

impl Evaluation {
    /// Every number of the enrichment that JSON can not hold, by its path (semaphore `checkAnyScalar`).
    fn check(&self, errs: &mut Vec<ConfigError>) {
        for (key, value) in &self.context_enrichment {
            let path = format!("evaluation.contextEnrichment.{}", shown_name(key));
            finite_numbers(&path, value, errs);
        }
    }
}

fn finite_numbers(path: &str, value: &Value, errs: &mut Vec<ConfigError>) {
    match value {
        Value::Number(number) => {
            if number.as_f64().is_some_and(|float| !float.is_finite()) {
                let reason = "expected a number that JSON can hold";
                errs.push(ConfigError::invalid(path, reason));
            }
        }
        Value::Sequence(items) => {
            for (at, item) in items.iter().enumerate() {
                finite_numbers(&format!("{path}[{at}]"), item, errs);
            }
        }
        Value::Mapping(entries) => {
            for (key, item) in entries {
                let key = key.as_str().map_or_else(String::new, shown_name);
                finite_numbers(&format!("{path}.{key}"), item, errs);
            }
        }
        Value::Tagged(tagged) => finite_numbers(path, &tagged.value, errs),
        Value::Null | Value::Bool(_) | Value::String(_) => {}
    }
}

/// Whether `name` matches `^[a-z][a-z0-9-]{0,62}$`, the name rule of semaphore (`flagspec.ValidName`) for flag sets,
/// connections and segments. The name `@public` of the merged public flag set can never match.
#[must_use]
pub fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && name.len() <= 63
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}
