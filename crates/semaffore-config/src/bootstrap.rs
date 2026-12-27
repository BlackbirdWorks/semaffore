//! The bootstrap file, `version: 2` (port of semaphore's `internal/relay/bootstrap`), restricted to the S3 and Valkey
//! use case. Keys that semaphore knows and semaffore does not implement are ignored and listed in
//! [`Bootstrap::ignored`]; one the relay cannot run without is refused.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use serde::Deserialize;
use serde::de::{MapAccess, Visitor};
use yaml_serde::Value;

use crate::UNWRITTEN;
use crate::apikey::ApiKey;
use crate::connection::Connection;
use crate::error::ConfigError;
use crate::ignored::{IgnoredKey, Unread};
use crate::overrides::Overrides;
use crate::rules::{SourceEntry, Tolerant, serve_layout, written_places};
use crate::scalar::{ByteSize, DelayOrZero, Duration};
use crate::spanattr::{check_header_name, check_span_header};
use crate::streaming::{Collector, EventStream, InProcess, Streams};
use crate::{ANY_KEYS, ENRICHMENT, shown_key, shown_name};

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

/// A secret reference: exactly one of an environment variable, a base64 variable or a file.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Secret {
    /// Name of an environment variable.
    pub from_env: Option<String>,
    /// Name of an environment variable holding base64.
    pub from_env_b64: Option<String>,
    /// Path of a file.
    pub from_file: Option<String>,
}

/// The names print, as in semaphore, each as [`shown_name`]: a secret can be written where a name belongs.
impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shown = |name: &Option<String>| name.as_deref().map(shown_name);
        f.debug_struct("Secret")
            .field("from_env", &shown(&self.from_env))
            .field("from_env_b64", &shown(&self.from_env_b64))
            .field("from_file", &shown(&self.from_file))
            .finish()
    }
}

impl Secret {
    pub(crate) fn check(&self, path: &str) -> Result<(), ConfigError> {
        // `parseSecretRef` (`secret.go`): one key with a non-empty value; a second key is refused even when empty
        let given = [&self.from_env, &self.from_env_b64, &self.from_file];
        let set = given.iter().filter(|v| v.is_some()).count();
        let filled = given
            .iter()
            .any(|v| v.as_deref().is_some_and(|s| !s.is_empty()));
        if set != 1 || !filled {
            return Err(ConfigError::invalid(
                path,
                "a secret takes exactly one of fromEnv, fromEnvB64, fromFile",
            ));
        }
        // `secretRefInvalid` (`validate.go`): the name of a variable, reported at the key of the reference
        for (key, name) in [
            ("fromEnv", &self.from_env),
            ("fromEnvB64", &self.from_env_b64),
        ] {
            if let Some(name) = name
                && !valid_env_name(name)
            {
                return Err(ConfigError::invalid(
                    format!("{path}.{key}"),
                    "invalid secret: not a valid environment variable name",
                ));
            }
        }
        Ok(())
    }
}

/// `envNameRE`: `^[A-Za-z_][A-Za-z0-9_]*$`.
fn valid_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// An admin key: a plain string or a secret reference.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum AdminKey {
    /// A plain key.
    Plain(ApiKey),
    /// A reference.
    Secret(Secret),
}

/// A plain key never prints.
impl std::fmt::Debug for AdminKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(_) => f.write_str("Plain(<redacted>)"),
            Self::Secret(secret) => f.debug_tuple("Secret").field(secret).finish(),
        }
    }
}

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

/// What the start does with a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Startup {
    /// Fail the start at `startTimeout` when the connection is not up.
    Wait,
    /// Only check; never block the start (also written as the empty string, which semaphore reads as unset).
    #[serde(alias = "")]
    Skip,
}

/// AWS credentials of a connection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Credentials {
    /// Provider: `chain` (default), `static`, `assumeRole`, `webIdentity`.
    #[serde(rename = "type")]
    pub kind: Option<CredentialsKind>,
    /// Role to assume.
    pub role_arn: Option<String>,
    /// Session name of the assumed role.
    pub session_name: Option<String>,
    /// External id of the assumed role.
    pub external_id: Option<Secret>,
    /// Token file of a web identity.
    pub token_file: Option<String>,
    /// The token service of `assumeRole` and `webIdentity`, in place of the one of the region.
    pub sts_endpoint: Option<String>,
    /// Static access key id.
    pub access_key_id: Option<Secret>,
    /// Static secret access key.
    pub secret_access_key: Option<Secret>,
    /// Static session token.
    pub session_token: Option<Secret>,
}

/// The credential provider kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CredentialsKind {
    /// Default provider chain (also written as the empty string).
    #[serde(alias = "")]
    Chain,
    /// Static keys.
    Static,
    /// Assume a role.
    AssumeRole,
    /// Web identity token.
    WebIdentity,
}

/// Connect and request timeouts of an S3 connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Timeouts {
    /// Connect timeout.
    pub connect: Option<Duration>,
    /// Request timeout.
    pub request: Option<Duration>,
}

/// Retry of an AWS client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Retry {
    /// Attempts, 1 to 20 (default 3).
    pub max_attempts: Option<i64>,
    /// Longest backoff.
    pub max_backoff: Option<Duration>,
}

/// Checksum mode of the AWS SDK.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChecksumMode {
    /// Default.
    #[serde(alias = "")]
    WhenSupported,
    /// Only when the operation requires it.
    WhenRequired,
}

/// TLS settings of a store connection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct StoreTls {
    /// Server name.
    pub server_name: Option<String>,
    /// CA bundle file.
    pub ca_bundle_file: Option<String>,
    /// Turn TLS on.
    #[serde(default)]
    pub enable: bool,
}

/// Valkey timeouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ValkeyTimeouts {
    /// Connect timeout.
    pub connect: Option<Duration>,
    /// Read and write timeout.
    pub io: Option<Duration>,
}

/// The `retry` block of a Valkey connection (semaphore `StoreRetry`).
///
/// Both keys are checked as semaphore checks them,
/// and for a Valkey connection, whose only reader here is the segment store, the block does one thing: it turns the
/// network retry of a lookup on or off. A lookup that failed on the network is sent again, after a pause of `2^n`
/// microseconds up to one second, until its `lookupTimeout` runs out; this holds only without a transaction
/// (`atomic: false`), because a `MULTI`/`EXEC` batch is never sent again. Neither key sets a count or a pause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct StoreRetry {
    /// 0 to 10, refused outside it. `0` turns the network retry off; any other value, or no value, turns it on. The
    /// number itself is not used: the `lookupTimeout` bounds the tries.
    pub attempts: Option<i64>,
    /// Up to 10 s, refused above it. Accepted and not used: the pause between two tries is fixed (see above).
    pub backoff: Option<Duration>,
}

/// Sentinel settings.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct StoreSentinel {
    /// Sentinel addresses `host:port`.
    pub addresses: Vec<String>,
    /// Name of the master.
    pub master_name: String,
    /// User name.
    pub username: Option<String>,
    /// Password reference.
    pub password: Option<Secret>,
}

/// Pipelining mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Pipelining {
    /// Always pipeline.
    Always,
    /// Decide by load (default); the empty string means the same.
    #[serde(alias = "")]
    Auto,
}

/// One flag file held in a Valkey key.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct RedisFlagFile {
    /// Key.
    pub key: String,
    /// Prefix.
    pub prefix: Option<String>,
}

/// A flag or segments entry of the default flag set.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagEntry {
    /// Connection name.
    pub connection: String,
    /// One object.
    pub key: Option<String>,
    /// Every object below a prefix.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub prefix: Option<String>,
}

/// The `flags` block: the flag set named `default`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct DefaultFlagSet {
    /// Flag files.
    pub sources: Vec<FlagEntry>,
    /// Segments files.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub segments: Vec<FlagEntry>,
    /// Plain string API keys; none means public.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub api_keys: Vec<ApiKey>,
}

/// A place that holds flag set files.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSetSource {
    /// Connection name.
    pub connection: String,
    /// Key prefix.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub prefix: Option<String>,
    /// One object.
    pub key: Option<String>,
}

/// The `flagSets` block.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSets {
    /// Time between two looks at the sources.
    pub poll_interval: Option<Duration>,
    /// Poll spread, 0 up to (not including) 1; default 0.1.
    pub jitter: Option<f64>,
    /// Object budget of one source per look.
    pub max_objects: Option<i64>,
    /// Ignored: the sources are only polled.
    #[serde(default)]
    pub event_accelerator: Unread,
    /// Sources.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub sources: Vec<FlagSetSource>,
}

/// LRU settings of lookup segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct LruSettings {
    /// Cached answers, 1 or more.
    pub max_entries: Option<i64>,
    /// Locks, 1 or more.
    pub shards: Option<i64>,
    /// Time a member is cached.
    pub ttl: Option<Duration>,
    /// Time a non-member is cached.
    pub negative_ttl: Option<Duration>,
}

/// Segment normalisation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Normalize {
    /// Ids as they are.
    #[serde(alias = "")]
    None,
    /// Trim and lower-case.
    TrimLower,
}

/// The circuit breaker of the lookup segments (`breaker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct BreakerSettings {
    /// `false` turns the breaker off; on when unset.
    pub enabled: Option<bool>,
    /// Consecutive failed lookups that open it, 1 or more.
    pub failures: Option<i64>,
    /// How long it stays open before one probe.
    pub cooldown: Option<Duration>,
}

/// The cap on the lookup calls that run at once on one connection (`concurrency`).
///
/// ```
/// let cap: semaffore_config::ConcurrencySettings = yaml_serde::from_str("{limit: 64}")?;
/// assert_eq!(cap.limit, Some(64));
/// # Ok::<(), yaml_serde::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ConcurrencySettings {
    /// The most that run at once; 0 or unset is no cap.
    pub limit: Option<i64>,
}

/// Tuning of the segment resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentTuning {
    /// The circuit breaker.
    pub breaker: Option<BreakerSettings>,
    /// The cap on lookup calls, an addition over semaphore.
    pub concurrency: Option<ConcurrencySettings>,
    /// Is semaphore's `breakerCooldown` written? It is removed, and refused.
    #[serde(default, deserialize_with = "written")]
    pub(crate) breaker_cooldown: bool,
    /// Is semaphore's `breakerFailures` written? Removed as well.
    #[serde(default, deserialize_with = "written")]
    pub(crate) breaker_failures: bool,
    /// Is semaphore's `noBreaker` written, `null` too? Removed as well: what to write in its place.
    #[serde(default, deserialize_with = "no_breaker")]
    pub(crate) no_breaker: Option<Replacement>,
    /// Normalisation.
    pub normalize: Option<Normalize>,
}

// an alias, or the derive takes the field for text borrowed from the file
type Replacement = &'static str;

// `noBreaker` says the opposite of `breaker.enabled`; a value that is not a boolean is never told
fn no_breaker<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Replacement>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        Bool(bool),
        Other(Unread),
    }
    Ok(Some(match Value::deserialize(deserializer)? {
        Value::Bool(true) => "breaker.enabled: false",
        Value::Bool(false) => "breaker.enabled: true, or remove the key",
        Value::Other(Unread) => "breaker.enabled with the opposite value of noBreaker",
    }))
}

// a key that is written, whatever its value, `null` too
fn written<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    Unread::deserialize(deserializer).map(|Unread| true)
}

/// The segment resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentResolver {
    /// Timeout of one call.
    pub call_timeout: Option<Duration>,
    /// Grace at shutdown.
    pub shutdown_grace: Option<Duration>,
    /// Overdue limit.
    pub max_overdue: Option<i64>,
    /// Longest id.
    pub max_id_bytes: Option<i64>,
    /// Default tuning.
    pub default: Option<SegmentTuning>,
}

/// The `segments` block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Segments {
    /// Whether `/readyz` waits for the first dial of each segment store in use (default true).
    pub wait_for_stores: Option<bool>,
    /// Cache defaults.
    pub lru: Option<LruSettings>,
    /// Resolver.
    pub resolver: Option<SegmentResolver>,
}

/// Listener role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    /// Client API (default).
    #[serde(alias = "")]
    Api,
    /// Probes, metrics.
    Ops,
}

/// Listener protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Protocol {
    /// HTTP/1.1.
    Http1,
    /// HTTP/2 cleartext.
    H2c,
    /// HTTP/2 over TLS.
    H2,
}

/// Self-signed certificate hosts.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SelfSigned {
    /// Hosts.
    #[serde(default, deserialize_with = "crate::rules::strict_string_list")]
    pub hosts: Vec<String>,
}

/// TLS of a listener.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Tls {
    /// Self-signed.
    pub self_signed: Option<SelfSigned>,
    /// Certificate file.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub cert_file: Option<String>,
    /// Key file.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub key_file: Option<String>,
    /// `1.2` or `1.3`.
    pub min_version: Option<String>,
    /// Certificate reference.
    pub cert: Option<Secret>,
    /// Key reference.
    pub key: Option<Secret>,
}

/// One listener.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Listener {
    /// TLS.
    pub tls: Option<Tls>,
    /// Name, `^[a-z][a-z0-9-]{0,62}$`.
    #[serde(default, deserialize_with = "crate::rules::strict_string")]
    pub name: String,
    /// Address `host:port`.
    pub address: Option<String>,
    /// Role.
    pub role: Option<Role>,
    /// Protocols.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub protocols: Vec<Protocol>,
    /// Most open connections, 0 or unset for no cap. semaphore has no such key and refuses a file that has it.
    pub max_connections: Option<i64>,
}

/// Shutdown tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Shutdown {
    /// Delay before the hard stop (may be `0`).
    pub drain_delay: Option<DelayOrZero>,
    /// Timeout.
    pub timeout: Option<Duration>,
}

/// pprof settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Pprof {
    /// On the ops listener.
    #[serde(default)]
    pub enabled: bool,
}

/// Ops listener tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Ops {
    /// pprof.
    pub pprof: Option<Pprof>,
}

/// Body limit of the evaluation endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct EvaluationEndpoints {
    /// Largest body.
    #[serde(default, deserialize_with = "crate::rules::strict_size")]
    pub max_body_size: Option<ByteSize>,
}

/// Config sync limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ConfigSync {
    /// Shortest time between two syncs asked by clients.
    pub min_interval: Option<Duration>,
}

/// The `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Server {
    /// In-process evaluation: read and checked, not served yet.
    #[serde(default)]
    pub in_process_evaluation: InProcess,
    /// Change streams: read and checked, not served yet.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub streams: Streams,
    /// Advertised change stream: read and checked, not served yet.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub ofrep_event_stream: EventStream,
    /// Ignored: no such endpoint here.
    #[serde(default)]
    pub validate_flags: Unread,
    /// Limits of a request of the data collector.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub collector: Collector,
    /// Unix socket of the api.
    pub unix_socket_path: Option<String>,
    /// Octal mode of the socket (default `0660`).
    pub unix_socket_mode: Option<String>,
    /// Listeners.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub listeners: Vec<Listener>,
    /// Shutdown.
    pub shutdown: Option<Shutdown>,
    /// Ops.
    pub ops: Option<Ops>,
    /// Evaluation endpoint limits.
    pub evaluation: Option<EvaluationEndpoints>,
    /// Config sync.
    pub config_sync: Option<ConfigSync>,
    /// Let clients move the clock of their evaluation (default true).
    pub allow_context_date_time: Option<bool>,
    /// Send the version headers (default true).
    pub version_header: Option<bool>,
    /// Hide the banner.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub hide_banner: bool,
}

/// Log level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LogLevel {
    /// Debug.
    Debug,
    /// Info (default).
    #[serde(alias = "")]
    Info,
    /// Warn.
    Warn,
    /// Error.
    Error,
}

/// Log format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LogFormat {
    /// JSON (default).
    #[serde(alias = "")]
    Json,
    /// Text.
    Text,
}

/// The `logging` block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Logging {
    /// Level.
    pub level: Option<LogLevel>,
    /// Format.
    pub format: Option<LogFormat>,
}

/// The `metrics` block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Metrics {
    /// On (default true).
    pub enabled: Option<bool>,
    /// Also the legacy `gofeatureflag_` names.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub legacy_names: bool,
    /// Per-flag labels.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub per_flag_labels: bool,
    /// Per-segment labels.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub per_segment_labels: bool,
    /// Bound of segment labels.
    #[serde(default, deserialize_with = "crate::rules::truncating_opt_i32")]
    pub max_segment_labels: Option<i32>,
}

/// Span attribute lists.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SpanAttributes {
    /// Request headers to record.
    #[serde(default)]
    pub request_headers: Vec<String>,
    /// Flag metadata keys to record.
    #[serde(default)]
    pub flag_metadata: Vec<String>,
    /// Headers never recorded.
    #[serde(default)]
    pub refused_headers: Vec<String>,
}

/// OpenTelemetry sampler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sampler {
    /// Always on.
    #[serde(alias = "")]
    AlwaysOn,
    /// Always off.
    AlwaysOff,
    /// By trace id ratio.
    Traceidratio,
    /// Parent based, on.
    ParentbasedAlwaysOn,
    /// Parent based, off.
    ParentbasedAlwaysOff,
    /// Parent based, ratio.
    ParentbasedTraceidratio,
}

/// The `tracing` block.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Tracing {
    /// OTLP endpoint.
    pub otlp_endpoint: Option<String>,
    /// Service name.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub service_name: Option<String>,
    /// Sampler.
    pub sampler: Option<Sampler>,
    /// Paths that start no span.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub skip_paths: Vec<String>,
    /// Span attributes.
    pub span_attributes: Option<SpanAttributes>,
    /// Trust the trace context of the caller.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub trusted_caller: bool,
}

/// The endpoint can carry user information, so only that it is set is shown.
impl std::fmt::Debug for Tracing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            otlp_endpoint,
            service_name,
            sampler,
            skip_paths,
            span_attributes,
            trusted_caller,
        } = self;
        f.debug_struct("Tracing")
            .field(
                "otlp_endpoint",
                &otlp_endpoint.as_ref().map(|_| "<redacted>"),
            )
            .field("service_name", service_name)
            .field("sampler", sampler)
            .field("skip_paths", skip_paths)
            .field("span_attributes", span_attributes)
            .field("trusted_caller", trusted_caller)
            .finish()
    }
}

impl Tracing {
    // Go `validator.observability`: skipPaths entries start with `/`; `otlpEndpoint` is an `http` or `https` URL with a
    // host, no user name or password (the text of the error never quotes it).
    // the faults of each of its three settings
    fn faults(&self) -> [Vec<ConfigError>; 3] {
        let mut paths = Vec::new();
        let mut endpoint_faults = Vec::new();
        for (index, entry) in self.skip_paths.iter().enumerate() {
            if !entry.starts_with('/') {
                paths.push(ConfigError::invalid(
                    format!("observability.tracing.skipPaths[{index}]"),
                    "expected a path that starts with /, an entry ending in * is a prefix",
                ));
            }
        }
        if let Some(endpoint) = self.otlp_endpoint.as_deref().filter(|e| !e.is_empty())
            && let Some(reason) = otlp_endpoint_problem(endpoint)
        {
            endpoint_faults.push(ConfigError::invalid(
                "observability.tracing.otlpEndpoint",
                reason,
            ));
        }
        let attributes = match self.span_attributes.as_ref().map(SpanAttributes::validate) {
            None | Some(Ok(())) => Vec::new(),
            Some(Err(ConfigError::Many(many))) => many,
            Some(Err(one)) => vec![one],
        };
        [paths, endpoint_faults, attributes]
    }
}

impl SpanAttributes {
    // Go `spanAttributesRule`: a refused name is a header name, an entry can go on a span; every bad entry is told.
    fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |list: &str, index: usize, reason: String| {
            ConfigError::invalid(
                format!("observability.tracing.spanAttributes.{list}[{index}]"),
                reason,
            )
        };
        let mut errs = Vec::new();
        for (index, name) in self.refused_headers.iter().enumerate() {
            if let Err(err) = check_header_name(name) {
                errs.push(invalid("refusedHeaders", index, err.to_string()));
            }
        }
        for (index, name) in self.request_headers.iter().enumerate() {
            if let Err(err) = check_span_header(name, &self.refused_headers) {
                errs.push(invalid("requestHeaders", index, err.to_string()));
            }
        }
        for (index, key) in self.flag_metadata.iter().enumerate() {
            if key.is_empty() {
                errs.push(invalid(
                    "flagMetadata",
                    index,
                    "empty metadata key".to_owned(),
                ));
            }
        }
        ConfigError::collect(errs)
    }
}

/// The `endpoint` rule of semaphore (`pkgs/validate`): a URL (it has `://`) is an http or https URL with a host and no
/// user name or password; anything else is a `host:port` without credentials, the port written in plain digits.
fn otlp_endpoint_problem(endpoint: &str) -> Option<&'static str> {
    if endpoint.contains("://") {
        return if valid_otlp_url(endpoint) {
            None
        } else {
            Some("expected an http or https URL with a host and no user name or password")
        };
    }
    if endpoint.contains('@') {
        return Some("credentials in the address are not allowed");
    }
    let plain_port = |port: &str| {
        !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
            && (port == "0" || !port.starts_with('0'))
            && port.parse::<u16>().is_ok_and(|p| p > 0)
    };
    match endpoint.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty()
                && plain_port(port)
                && (host.starts_with('[') && host.ends_with(']')
                    || !host.contains([':', '[', ']'])) =>
        {
            None
        }
        _ => Some("expected host:port"),
    }
}

fn valid_otlp_url(endpoint: &str) -> bool {
    let Some(rest) = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
    else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let port_ok = |port: &str| port.parse::<u16>().is_ok_and(|p| p > 0);
    let host_ok = match authority.rsplit_once(':') {
        Some((host, port)) if !authority.ends_with(']') => !host.is_empty() && port_ok(port),
        _ => !authority.is_empty(),
    };
    host_ok
        && !authority.contains('@')
        && !authority.contains(char::is_whitespace)
        && !rest.contains(char::is_whitespace)
}

/// The `observability` block.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Observability {
    /// Logging.
    pub logging: Option<Logging>,
    /// Metrics.
    pub metrics: Option<Metrics>,
    /// Tracing.
    pub tracing: Option<Tracing>,
}

/// Exporter kinds semaffore implements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExporterKind {
    /// Usage counters in Valkey, in semaphore's key layout.
    Valkey,
}

/// Overflow policy of an exporter queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OverflowPolicy {
    /// Drop the new event (default).
    #[serde(alias = "")]
    DropNewest,
    /// Drop the oldest event.
    DropOldest,
    /// Block the producer.
    Block,
}

/// What to do with a batch when retries are over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnExhausted {
    /// Keep (default).
    #[serde(alias = "")]
    Keep,
    /// Drop.
    Drop,
}

/// Retry of an exporter flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ExporterRetry {
    /// Attempts, 1 to 20 (default 5).
    pub max_attempts: Option<i64>,
    /// First backoff.
    pub initial_backoff: Option<Duration>,
    /// Largest backoff.
    pub max_backoff: Option<Duration>,
    /// Longest total time.
    pub max_elapsed: Option<Duration>,
    /// After the last attempt.
    pub on_exhausted: Option<OnExhausted>,
}

/// An exporter of the `valkey` kind.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Exporter {
    /// Kind.
    pub kind: ExporterKind,
    /// Connection name of a Valkey connection.
    pub connection: Option<String>,
    /// Read connection name (semaphore: the connection of the usage read route of its ops port; semaffore has no such
    /// route, so the relay refuses to start with it).
    pub read_connection: Option<String>,
    /// Free text pairs of the exporter. semaphore sends them only from its webhook exporter; a usage exporter on
    /// Valkey does nothing with them, here as there.
    #[serde(default, deserialize_with = "crate::rules::strict_string_map")]
    pub meta: BTreeMap<String, String>,
    /// Key prefix.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub key_prefix: Option<String>,
    /// Event type the exporter takes.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub event_type: Option<String>,
    /// Flush interval.
    pub flush_interval: Option<Duration>,
    /// Events held in memory (default 100000).
    pub max_event_in_memory: Option<i64>,
    /// Retry.
    pub retry: Option<ExporterRetry>,
    /// Queue bytes.
    #[serde(default, deserialize_with = "crate::rules::strict_size")]
    pub max_bytes: Option<ByteSize>,
    /// Block timeout.
    pub block_timeout: Option<Duration>,
    /// Drain timeout.
    pub drain_timeout: Option<Duration>,
    /// Overflow policy.
    pub overflow_policy: Option<OverflowPolicy>,
    /// Hourly counters retention.
    pub hourly_retention: Option<Duration>,
    /// Daily counters retention.
    pub daily_retention: Option<Duration>,
    /// Last-used retention (`0` or a duration).
    pub last_used_retention: Option<DelayOrZero>,
    /// Hourly buckets (default on; `false` turns them off).
    pub hourly_buckets: Option<bool>,
    /// Daily buckets (default on; `false` turns them off).
    pub daily_buckets: Option<bool>,
    /// Roll up.
    pub roll_up: Option<bool>,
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
/// assert_eq!(bootstrap.written.base_url, None);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Written {
    /// `connections`.
    pub connections: BTreeMap<String, Connection>,
    /// `server.streams.allowedOrigins`.
    pub allowed_origins: Vec<String>,
    /// `server.ofrepEventStream.baseUrl`.
    pub base_url: Option<String>,
}

// the URL settings are as written: they can hold a user name and a password
impl std::fmt::Debug for Written {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Written")
            .field("connections", &self.connections)
            .field("allowed_origins", &self.allowed_origins.len())
            .field("base_url", &self.base_url.is_some())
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

/// Exporters of a kind with no adapter are left out whole: their keys are not modelled here.
fn served_exporters<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Exporter>, D::Error> {
    Option::<BTreeMap<String, AnyKeys>>::deserialize(deserializer)?
        .unwrap_or_default()
        .into_iter()
        .map(|(name, AnyKeys(entry))| (name, entry))
        .filter(|(_, entry)| !IgnoredKey::unserved_exporter(entry))
        .map(|(name, entry)| match Exporter::deserialize(entry) {
            Ok(exporter) => Ok((name, exporter)),
            Err(error) => Err(serde::de::Error::custom(format!(
                "exporters.{}: {error}",
                shown_key(&name)
            ))),
        })
        .collect()
}

impl Bootstrap {
    /// Read and validate a bootstrap file, with the command line flags and variables applied over it (semaphore
    /// `bootstrap.Parse`): a value from there that is refused names its source in the error.
    ///
    /// # Errors
    /// [`ConfigError::NotSupported`] for a setting the relay cannot run without, a YAML error for a syntax, unknown key
    /// or type problem, [`ConfigError::Invalid`] for a broken rule or an overridden value that is not allowed.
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
    /// assert!(bootstrap.connections.contains_key("control"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_with(text: &str, overrides: &Overrides) -> Result<Self, ConfigError> {
        let empty = || ConfigError::invalid("version", "version 2 required");
        // a connection that cannot be served is told before the typed reading, which may refuse the file for something
        // else first. A tree too deep for this reading is left to the typed one, which names the unknown key as
        // semaphore does.
        ConfigError::read_blocks(text)?;
        let tree = ConfigError::read_bootstrap::<AnyKeys>(text);
        if let Ok(Some(AnyKeys(tree))) = &tree {
            // first: every text told after this holds only names that passed
            refuse_bad_names(tree)?;
            refuse_unusable(tree)?;
        }
        let mut parsed: Self = ConfigError::read_bootstrap(text)?.ok_or_else(empty)?;
        let AnyKeys(tree) = tree?.ok_or_else(empty)?;
        let (mut errs, sources) = overrides.apply(&mut parsed);
        // a load takes the first of what the relay cannot run without
        let (refused, rules) = parsed.validate_all(false, &BTreeSet::new());
        match refused.into_iter().next() {
            Some(one) => errs.push(one),
            None => errs.extend(rules),
        }
        let errs = errs
            .into_iter()
            .map(|error| error.naming(&sources))
            .collect();
        ConfigError::collect(errs)?;
        if !parsed.has_flag_sources() {
            return Err(ConfigError::invalid(
                "flagSets",
                "the bootstrap file has neither flagSets.sources nor flags.sources",
            ));
        }
        parsed.finish(&tree);
        Ok(parsed)
    }

    /// What a checked file also holds.
    fn finish(&mut self, tree: &Value) {
        self.written = Written {
            connections: self.connections.clone(),
            allowed_origins: self.server.streams.allowed_origins().to_vec(),
            base_url: self.server.ofrep_event_stream.base_url().map(str::to_owned),
        };
        self.urls_as_read();
        self.ignored = IgnoredKey::collect(tree, self);
        self.unusable_connections = Connection::unusable(tree);
    }

    /// For `semaffore check`: every fault of a file that is refused. It is read field by field, so that a refused
    /// value, an unknown key or a repeated key costs only its own field, and every rule of what is left is told (names,
    /// connection types and the rules of the values, the functions [`Bootstrap::from_yaml_with`] takes its first fault
    /// from). A rule about a value that does not decode is left out.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nflagSets:\n  jitter: 7\n  maxObjects: x\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert_eq!(checked.faults.len(), 1);
    /// assert!(checked.rules.iter().any(|rule| rule.starts_with("flagSets.jitter: ")));
    /// ```
    #[must_use]
    pub fn check_rules(text: &str, overrides: &Overrides) -> Checked {
        let (read, raw) = ConfigError::read_tolerant::<Self, AnyKeys>(text, false);
        let Tolerant {
            value,
            faults,
            mut lost,
            places,
            cut,
        } = read;
        // the rules are judged on a reading where what is refused still counts as written
        let standing = ConfigError::read_tolerant::<Self, AnyKeys>(text, true).0;
        let (standing, rule_places) = (standing.value, standing.places);
        lost.extend(refused_paths(&faults));
        let tree = raw.map(|AnyKeys(tree)| tree);
        let mut errs: Vec<ConfigError> = Vec::new();
        if let Some(tree) = &tree {
            errs.extend(bad_names(tree));
            errs.extend(unusable_used(tree));
        }
        let Some(mut parsed) = value else {
            return Checked {
                faults,
                rules: errs.iter().map(ToString::to_string).collect(),
                part: None,
                lost,
                places,
            };
        };
        // a connection whose settings are refused is still one the file declares
        let declared: BTreeSet<&str> = tree
            .as_ref()
            .and_then(|tree| IgnoredKey::get(tree, "connections"))
            .and_then(Value::as_mapping)
            .into_iter()
            .flatten()
            .filter_map(|(name, _)| name.as_str())
            .collect();
        let written = standing.unwrap_or_else(|| parsed.clone());
        let together = written.together(overrides, &declared, &rule_places);
        let (overridden, sources) = overrides.apply(&mut parsed);
        errs.extend(overridden);
        let (refused, rules) = parsed.validate_all(true, &declared);
        errs.extend(refused.into_iter().chain(rules));
        parsed.layout_without_refused_roles(&lost, &places, &mut errs);
        // the rule reads the two lists of sources: it says nothing of a list that is written and not read
        let sources_lost = lost.iter().any(|path| {
            ["flagSets", "flags"]
                .iter()
                .any(|block| path == block || within(path, &format!("{block}.sources")))
        });
        if !parsed.has_flag_sources() && !sources_lost && !cut {
            errs.push(ConfigError::invalid(
                "flagSets",
                "the bootstrap file has neither flagSets.sources nor flags.sources",
            ));
        }
        // the reader names no path for a connection that is not declared
        let unknown: Vec<String> = parsed
            .connection_refs()
            .filter(|(_, name)| !parsed.connections.contains_key(*name) && !declared.contains(name))
            .filter(|(_, name)| *name != UNWRITTEN)
            .map(|(path, _)| written_places(&path, &places))
            .collect();
        let lines = ConfigError::lines_of_paths(text, unknown.iter().map(String::as_str));
        let mut unknown = unknown.into_iter().zip(lines);
        // a rule that reads the credential type is not one of the file when the type is refused
        let mut together = together;
        together
            .retain(|line| !reads_refused_type(line, &lost) && !reads_refused_value(line, &lost));
        let no_connections = lost.iter().any(|path| path == "connections");
        let mut rules: Vec<String> = errs
            .into_iter()
            .map(|error| error.naming(&sources).to_string())
            .map(|line| written_places(&line, &places))
            .filter(|line| {
                !line.contains(UNWRITTEN)
                    && if of_presence(line) {
                        together.contains(line)
                    } else {
                        !unjudged(line, &lost)
                    }
            })
            .filter_map(|line| {
                if !line.starts_with("connection: ") {
                    return Some(line);
                }
                match unknown.next() {
                    _ if no_connections => None,
                    Some((path, Some(at))) => Some(format!("{line} ({path}, line {at})")),
                    Some((_, None)) | None => Some(line),
                }
            })
            .collect();
        // one that only the stand-ins show
        let shown: BTreeSet<String> = rules.iter().cloned().collect();
        rules.extend(together.into_iter().filter(|line| !shown.contains(line)));
        if let Some(tree) = &tree {
            parsed.finish(tree);
        }
        parsed.names_as_told();
        Checked {
            faults,
            rules,
            part: Some(parsed),
            lost,
            places,
        }
    }

    /// A listener whose role is refused stands as `api`, so two of one role among the others would be told of it
    /// alone, which is not told: they are judged once more without it.
    fn layout_without_refused_roles(
        &self,
        lost: &[String],
        places: &BTreeMap<String, Vec<usize>>,
        errs: &mut Vec<ConfigError>,
    ) {
        let mut others = self.clone();
        let mut refused = false;
        for (at, listener) in others.server.listeners.iter_mut().enumerate() {
            let role = written_places(&format!("server.listeners[{at}].role"), places);
            if lost.contains(&role) {
                // a listener without an address takes no part
                listener.address = None;
                refused = true;
            }
        }
        if !refused {
            return;
        }
        let mut found = Vec::new();
        serve_layout(&others, &mut found);
        let told: BTreeSet<String> = errs.iter().map(ToString::to_string).collect();
        errs.extend(found.into_iter().filter(|e| !told.contains(&e.to_string())));
    }

    /// Every connection and exporter name, and every reference to one, as a finding may tell it: a refused file can
    /// hold `password:value` as a name, and what a check says of the rest of such a file names its connections.
    fn names_as_told(&mut self) {
        fn renamed<T>(map: &mut BTreeMap<String, T>, told: &BTreeMap<String, String>) {
            *map = std::mem::take(map)
                .into_iter()
                .map(|(name, value)| (told.get(&name).cloned().unwrap_or(name), value))
                .collect();
        }
        let flags = self.flags.iter_mut();
        let entries = flags.flat_map(|flags| flags.sources.iter_mut().chain(&mut flags.segments));
        let sets = self.flag_sets.iter_mut();
        let sources = sets.flat_map(|sets| sets.sources.iter_mut());
        let exporters = self.exporters.values_mut();
        let used =
            exporters.flat_map(|one| one.connection.iter_mut().chain(&mut one.read_connection));
        let mut references: Vec<&mut String> = entries
            .map(|entry| &mut entry.connection)
            .chain(sources.map(|source| &mut source.connection))
            .chain(used)
            .collect();
        let told = told_apart(
            self.connections
                .keys()
                .chain(self.unusable_connections.keys())
                .chain(references.iter().map(|name| &**name)),
        );
        renamed(&mut self.connections, &told);
        renamed(&mut self.unusable_connections, &told);
        for name in &mut references {
            if let Some(shown) = told.get(name.as_str()) {
                name.clone_from(shown);
            }
        }
        let told = told_apart(self.exporters.keys());
        renamed(&mut self.exporters, &told);
    }

    /// The broken rules of what is written together, of a reading where every refused value has a stand-in: the other
    /// rules of such a reading would judge the stand-ins.
    fn together(
        mut self,
        overrides: &Overrides,
        declared: &BTreeSet<&str>,
        places: &BTreeMap<String, Vec<usize>>,
    ) -> Vec<String> {
        let (_, sources) = overrides.apply(&mut self);
        let (refused, rules) = self.validate_all(true, declared);
        refused
            .into_iter()
            .chain(rules)
            .map(|error| error.naming(&sources).to_string())
            .map(|line| written_places(&line, places))
            .filter(|line| of_presence(line) && !line.contains(UNWRITTEN))
            .collect()
    }

    /// Every value of a bootstrap file that does not decode, with its key path and line, never a value; empty for a
    /// file that decodes.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    ///
    /// assert_eq!(Bootstrap::read_faults("version: 2\nflags: 1\nflagSets: 2\n").len(), 2);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        ConfigError::read_tolerant::<Self, AnyKeys>(text, false)
            .0
            .faults
    }

    /// The line of the deepest part of each path (`server.listeners[0].name`) that the text writes; the text is
    /// parsed once for all of them.
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    ///
    /// let text = "version: 2\nflags:\n  x: 1\n";
    /// assert_eq!(Bootstrap::lines_of(text, ["flags.x"].into_iter()), [Some(3)]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(text: &str, paths: impl Iterator<Item = &'a str>) -> Vec<Option<usize>> {
        ConfigError::lines_of_paths(text, paths)
    }

    /// Every URL setting of the checked file is held as the `url` library read it, never as the text of the file.
    fn urls_as_read(&mut self) {
        for connection in self.connections.values_mut() {
            if let Connection::S3(s3) = connection {
                s3.urls_as_read();
            }
        }
        self.server.streams.as_read();
        self.server.ofrep_event_stream.as_read();
    }

    /// `HasFlagSources`: the file names a place to read flags from. semaphore's `Load` refuses a file without one.
    fn has_flag_sources(&self) -> bool {
        self.flag_sets
            .as_ref()
            .is_some_and(|f| !f.sources.is_empty())
            || self.flags.as_ref().is_some_and(|f| !f.sources.is_empty())
    }

    /// Every place that names a connection: its key path and the name, in the order of the check.
    fn connection_refs(&self) -> impl Iterator<Item = (String, &str)> {
        let block = self.flags.iter().flat_map(|flags| {
            let sources = flags
                .sources
                .iter()
                .enumerate()
                .map(|entry| ("sources", entry));
            let segments = flags
                .segments
                .iter()
                .enumerate()
                .map(|entry| ("segments", entry));
            sources.chain(segments).map(|(list, (at, entry))| {
                (
                    format!("flags.{list}[{at}].connection"),
                    entry.connection.as_str(),
                )
            })
        });
        let sets = self.flag_sets.iter().flat_map(|sets| {
            sets.sources.iter().enumerate().map(|(at, source)| {
                (
                    format!("flagSets.sources[{at}].connection"),
                    source.connection.as_str(),
                )
            })
        });
        let exporters = self.exporters.iter().flat_map(|(name, exporter)| {
            let own = exporter.connection.iter().map(|c| ("connection", c));
            let read = exporter.read_connection.iter().filter(|c| !c.is_empty());
            own.chain(read.map(|c| ("readConnection", c)))
                .map(move |(key, connection)| {
                    (
                        format!("exporters.{}.{key}", shown_key(name)),
                        connection.as_str(),
                    )
                })
        });
        block.chain(sets).chain(exporters)
    }

    /// Every failure, in the order of the checks, as semaphore's `validate` collects them (`v.failf`): first what the
    /// relay cannot run without, then the broken rules. With `every`, the blocks that a load stops at the first fault
    /// of are told whole.
    fn validate_all(
        &self,
        every: bool,
        declared: &BTreeSet<&str>,
    ) -> (Vec<ConfigError>, Vec<ConfigError>) {
        let mut refused: Vec<ConfigError> = Vec::new();
        let mut errs: Vec<ConfigError> = Vec::new();
        if self.version != VERSION {
            errs.push(ConfigError::invalid("version", "version 2 required"));
        }
        let known = |name: &str| self.connections.contains_key(name) || declared.contains(name);
        for (name, connection) in &self.connections {
            connection.check_declared(&shown_key(name), &mut errs, &mut refused);
        }
        for (_, connection) in self.connection_refs() {
            if !known(connection) {
                errs.push(ConfigError::invalid(
                    "connection",
                    format!(
                        "{:?} is not a connection of the file",
                        shown_key(connection)
                    ),
                ));
            }
        }
        self.validate_sections(&mut errs);
        self.validate_flag_sets(&mut errs);
        self.server.check_streaming(&mut errs);
        self.validate_config_sync(&mut errs);
        for (index, listener) in self.server.listeners.iter().enumerate() {
            if listener.max_connections.is_some_and(|max| max < 0) {
                errs.push(ConfigError::invalid(
                    format!("server.listeners[{index}].maxConnections"),
                    "expected zero (no cap) or more",
                ));
            }
            if !valid_name(&listener.name) {
                errs.push(ConfigError::invalid(
                    format!("server.listeners[{index}].name"),
                    "name does not match ^[a-z][a-z0-9-]{0,62}$",
                ));
            }
        }
        self.validate_served_keys(&mut errs, every);
        for (index, key) in self.auth.admin_keys.iter().enumerate() {
            match key {
                AdminKey::Plain(key) if key.expose().is_empty() => {
                    errs.push(ConfigError::invalid(
                        format!("auth.adminKeys[{index}]"),
                        "an admin key is not empty",
                    ));
                }
                AdminKey::Secret(secret) => {
                    if let Err(err) = secret.check(&format!("auth.adminKeys[{index}]")) {
                        errs.push(err);
                    }
                }
                AdminKey::Plain(_) => {}
            }
        }
        (refused, errs)
    }

    /// `flagSets`: the polling bounds and the sources (`validate_refs.go`: `pollingBounds`, `flagSets`, `sourceKey`).
    fn validate_flag_sets(&self, errs: &mut Vec<ConfigError>) {
        let Some(sets) = &self.flag_sets else {
            return;
        };
        if let Some(jitter) = sets.jitter
            && !(0.0..MAX_JITTER).contains(&jitter)
        {
            errs.push(ConfigError::invalid(
                "flagSets.jitter",
                "expected a number from 0 up to, not including, 1",
            ));
        }
        if let Some(interval) = sets.poll_interval
            && interval.get() < MIN_POLL_INTERVAL
        {
            errs.push(ConfigError::invalid(
                "flagSets.pollInterval",
                "expected at least 1s",
            ));
        }
        if sets.max_objects.is_some_and(|n| n < 1) {
            errs.push(ConfigError::invalid(
                "flagSets.maxObjects",
                "expected a positive integer",
            ));
        }
        if sets.sources.is_empty() && self.flags.is_none() {
            errs.push(ConfigError::invalid(
                "flagSets.sources",
                "name at least one source: a connection and a prefix",
            ));
        }
        for (index, source) in sets.sources.iter().enumerate() {
            let base = format!("flagSets.sources[{index}]");
            // semaphore keeps a plain string: an empty key or prefix is an unset one
            let (key, prefix) = (
                place_of(source.key.as_deref()),
                place_of(source.prefix.as_deref()),
            );
            if let Some(connection) = self.connections.get(&source.connection) {
                let entry = SourceEntry {
                    base: &base,
                    connection: &shown_key(&source.connection),
                    key,
                    prefix,
                };
                connection.check_source(&entry, errs);
            }
            if let Some(prefix) = prefix
                && (prefix.starts_with('/') || prefix.contains('\0') || prefix.contains(".."))
            {
                errs.push(ConfigError::invalid(
                    format!("{base}.prefix"),
                    "expected a key prefix without a leading slash and without ..",
                ));
            }
            if let Some(first) = sets.sources.iter().take(index).position(|s| {
                s.connection == source.connection
                    && place_of(s.key.as_deref()) == key
                    && place_of(s.prefix.as_deref()) == prefix
            }) {
                errs.push(ConfigError::invalid(
                    base,
                    format!("same connection and prefix as flagSets.sources[{first}]"),
                ));
            }
        }
    }

    /// The tracing section and the server keys that this relay does not serve.
    fn validate_served_keys(&self, errs: &mut Vec<ConfigError>, every: bool) {
        let load_takes = if every { usize::MAX } else { 1 };
        if let Some(tracing) = &self.observability.tracing {
            let [paths, endpoint, attributes] = tracing.faults();
            if every {
                errs.extend(paths.into_iter().chain(endpoint).chain(attributes));
            } else if let Some(first) = paths.into_iter().chain(endpoint).next() {
                errs.push(first);
            } else {
                errs.extend(attributes);
            }
        }
        let server = &self.server;
        let sockets = [
            (server.unix_socket_path.is_some(), "server.unixSocketPath"),
            (server.unix_socket_mode.is_some(), "server.unixSocketMode"),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .map(|(_, key)| ConfigError::not_supported(key));
        let listeners = server
            .listeners
            .iter()
            .enumerate()
            .flat_map(|(at, listener)| listener.tls_faults(&format!("server.listeners[{at}]")));
        errs.extend(sockets.chain(listeners).take(load_takes));
    }

    /// `server.configSync.minInterval` (`server_settings.go`: `configSync`): from 1s, at most the wait of a request,
    /// at most `flagSets.pollInterval`.
    fn validate_config_sync(&self, errs: &mut Vec<ConfigError>) {
        const PATH: &str = "server.configSync.minInterval";
        let Some(min) = self.server.config_sync.and_then(|c| c.min_interval) else {
            return;
        };
        let min = min.get();
        if min < MIN_POLL_INTERVAL {
            errs.push(ConfigError::invalid(PATH, "expected at least 1s"));
        }
        if min > CONFIG_SYNC_WAIT {
            errs.push(ConfigError::invalid(
                PATH,
                "expected at most 2s, the longest a request waits for a check",
            ));
        }
        if let Some(interval) = self.flag_sets.as_ref().and_then(|s| s.poll_interval)
            && min > interval.get()
        {
            errs.push(ConfigError::invalid(
                PATH,
                format!(
                    "expected at most flagSets.pollInterval ({})",
                    humantime(interval.get())
                ),
            ));
        }
    }
}

/// A duration as semaphore words it (`bootstrap.Duration.String`): whole seconds as `60s`, any other in the standard
/// form of Go (`1.5s`, `500ms`, `1m30.5s`).
fn humantime(d: std::time::Duration) -> String {
    if d.subsec_nanos() == 0 {
        return format!("{}s", d.as_secs());
    }
    let nanos = d.as_nanos();
    if nanos < 1_000_000 {
        return if nanos < 1_000 {
            format!("{nanos}ns")
        } else {
            format!("{}µs", trim_fraction(nanos, 1_000))
        };
    }
    if nanos < 1_000_000_000 {
        return format!("{}ms", trim_fraction(nanos, 1_000_000));
    }
    let secs = d.as_secs();
    let (hours, minutes, whole) = (secs / 3600, secs / 60 % 60, secs % 60);
    let seconds = trim_fraction(
        u128::from(whole)
            .saturating_mul(1_000_000_000)
            .saturating_add(u128::from(d.subsec_nanos())),
        1_000_000_000,
    );
    match (hours, minutes) {
        (0, 0) => format!("{seconds}s"),
        (0, m) => format!("{m}m{seconds}s"),
        (h, m) => format!("{h}h{m}m{seconds}s"),
    }
}

/// `value / unit` with its fraction, no trailing zeros.
fn trim_fraction(value: u128, unit: u128) -> String {
    let whole = value.checked_div(unit).unwrap_or(0);
    let rest = value.checked_rem(unit).unwrap_or(0);
    if rest == 0 {
        return whole.to_string();
    }
    let width = unit.to_string().len().saturating_sub(1);
    let fraction = format!("{rest:0width$}");
    format!("{whole}.{}", fraction.trim_end_matches('0'))
}

/// The most hosts of `tls.selfSigned.hosts` (`maxSelfSignedHosts`).
const MAX_SELF_SIGNED_HOSTS: usize = 32;

/// The longest DNS name of a certificate (`maxHostNameLength`).
const MAX_HOST_NAME_BYTES: usize = 253;

/// A DNS name of labels of at most 63 letters, digits and hyphens, with an optional wildcard first label (`hostNameRE`).
fn valid_host_name(host: &str) -> bool {
    if host.len() > MAX_HOST_NAME_BYTES {
        return false;
    }
    let name = host.strip_prefix("*.").unwrap_or(host);
    !name.is_empty()
        && name.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
}

impl Secret {
    fn is_set(&self) -> bool {
        [&self.from_env, &self.from_env_b64, &self.from_file]
            .iter()
            .any(|v| v.is_some())
    }
}

impl Listener {
    /// The most open connections of the listener; `None` for no cap (`maxConnections` unset, null or zero).
    #[must_use]
    pub fn connection_cap(&self) -> Option<NonZeroUsize> {
        self.max_connections
            .and_then(|max| usize::try_from(max).ok())
            .and_then(NonZeroUsize::new)
    }

    /// The protocols and the `tls` block (`validate_listener_tls.go`): `h2` is TLS (with a generated certificate when the
    /// listener gives none), `h2c` is cleartext and refuses both. Every failure, a load takes the first; never a value.
    fn tls_faults(&self, base: &str) -> Vec<ConfigError> {
        let mut found = Vec::new();
        let with_h2 = self.protocols.contains(&Protocol::H2);
        for (index, proto) in self.protocols.iter().enumerate() {
            let path = format!("{base}.protocols[{index}]");
            if let Some(first) = self.protocols.iter().position(|p| p == proto)
                && first != index
            {
                found.push(ConfigError::invalid(
                    path.clone(),
                    format!("same protocol as protocols[{first}]"),
                ));
            }
            if *proto == Protocol::H2c && (self.tls.is_some() || with_h2) {
                found.push(ConfigError::invalid(
                    path,
                    "h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)",
                ));
            }
        }
        if let Some(tls) = &self.tls {
            tls.faults(&format!("{base}.tls"), &mut found);
        }
        found
    }
}

impl Tls {
    fn faults(&self, base: &str, found: &mut Vec<ConfigError>) {
        let files = self.cert_file.as_deref().is_some_and(|f| !f.is_empty())
            || self.key_file.as_deref().is_some_and(|f| !f.is_empty());
        let refs = self.cert.as_ref().is_some_and(Secret::is_set)
            || self.key.as_ref().is_some_and(Secret::is_set);
        if files && refs {
            found.push(ConfigError::invalid(
                base,
                "one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate",
            ));
        }
        let cert_file = self.cert_file.as_deref().is_some_and(|f| !f.is_empty());
        let key_file = self.key_file.as_deref().is_some_and(|f| !f.is_empty());
        if cert_file != key_file {
            let missing = if cert_file { "keyFile" } else { "certFile" };
            found.push(ConfigError::invalid(
                format!("{base}.{missing}"),
                "certFile and keyFile go together",
            ));
        }
        let cert = self.cert.as_ref().is_some_and(Secret::is_set);
        let key = self.key.as_ref().is_some_and(Secret::is_set);
        if cert != key {
            let missing = if cert { "key" } else { "cert" };
            found.push(ConfigError::invalid(
                format!("{base}.{missing}"),
                "cert and key go together",
            ));
        }
        for (name, secret) in [("cert", &self.cert), ("key", &self.key)] {
            if let Some(secret) = secret {
                let path = format!("{base}.{name}");
                found.extend(secret.check(&path).err());
                if secret.from_file.as_deref().is_some_and(|f| !f.is_empty()) {
                    found.push(ConfigError::invalid(
                        path,
                        "fromFile is not accepted here: use certFile and keyFile, which are read again when the files change",
                    ));
                }
            }
        }
        if let Some(self_signed) = &self.self_signed {
            if files || refs {
                found.push(ConfigError::invalid(
                    format!("{base}.selfSigned"),
                    "only without certFile, keyFile, cert and key",
                ));
            }
            self_signed.faults(&format!("{base}.selfSigned.hosts"), found);
        }
        // `applyDefaults` (`defaults.go`) turns an empty minVersion into 1.2 before the check
        if let Some(version) = self.min_version.as_deref().filter(|v| !v.is_empty())
            && !matches!(version, "1.2" | "1.3")
        {
            found.push(ConfigError::invalid(
                format!("{base}.minVersion"),
                "expected one of: 1.2, 1.3",
            ));
        }
    }
}

impl SelfSigned {
    fn faults(&self, path: &str, found: &mut Vec<ConfigError>) {
        if self.hosts.len() > MAX_SELF_SIGNED_HOSTS {
            found.push(ConfigError::invalid(
                path,
                format!("expected at most {MAX_SELF_SIGNED_HOSTS} hosts"),
            ));
        }
        for (index, host) in self.hosts.iter().enumerate() {
            if host.parse::<std::net::IpAddr>().is_err() && !valid_host_name(host) {
                found.push(ConfigError::invalid(
                    format!("{path}[{index}]"),
                    "expected a DNS name or an IP address",
                ));
            }
        }
    }
}

fn place_of(text: Option<&str>) -> Option<&str> {
    text.filter(|t| !t.is_empty())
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

/// The connections that flags, segments files or usage counts go through.
fn used_connections(root: &Value) -> Vec<&str> {
    let flags = [
        ["flags", "sources"],
        ["flags", "segments"],
        ["flagSets", "sources"],
    ]
    .into_iter()
    .filter_map(|[block, key]| IgnoredKey::get(IgnoredKey::get(root, block)?, key)?.as_sequence())
    .flatten();
    let exporters = IgnoredKey::get(root, "exporters")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .map(|(_, exporter)| exporter)
        .filter(|exporter| !IgnoredKey::unserved_exporter(exporter));
    flags
        .chain(exporters)
        .filter_map(|entry| IgnoredKey::get(entry, "connection")?.as_str())
        .collect()
}

/// `validator.name` (`validate.go`): the one rule for the name of a connection and of an exporter, of any type or kind.
/// A secret written where a name belongs (`password:value`) breaks it, and is told up to its `:`.
fn refuse_bad_names(root: &Value) -> Result<(), ConfigError> {
    ConfigError::collect(bad_names(root))
}

fn bad_names(root: &Value) -> Vec<ConfigError> {
    let mut errs = Vec::new();
    for block in ["connections", "exporters"] {
        let mut names: Vec<&str> = IgnoredKey::get(root, block)
            .and_then(Value::as_mapping)
            .into_iter()
            .flatten()
            .filter_map(|(name, _)| name.as_str())
            .collect();
        names.sort_unstable();
        for name in names {
            let why = if name == "default" {
                "name \"default\" is reserved"
            } else if !valid_name(name) {
                "name does not match ^[a-z][a-z0-9-]{0,62}$"
            } else {
                continue;
            };
            errs.push(ConfigError::invalid(
                format!("{block}.{}", shown_key(name)),
                why,
            ));
        }
    }
    errs
}

// A connection of a type with no adapter cannot be ignored when flags or usage counts need it: the relay would serve
// without those flags, or lose the counts, while it reports ready.
fn refuse_unusable(root: &Value) -> Result<(), ConfigError> {
    unusable_used(root).into_iter().next().map_or(Ok(()), Err)
}

fn unusable_used(root: &Value) -> Vec<ConfigError> {
    let used = used_connections(root);
    Connection::unusable(root)
        .into_iter()
        .filter(|(name, _)| used.contains(&name.as_str()))
        .map(|(name, kind)| {
            ConfigError::not_supported(format!("connections.{}.type: {kind}", shown_key(&name)))
        })
        .collect()
}

/// What [`Bootstrap::check_rules`] tells of a refused file.
#[derive(Debug)]
pub struct Checked {
    /// Every value that does not decode and every key that is refused, with its key path and line, never a value.
    pub faults: Vec<String>,
    /// Every broken rule of what decodes.
    pub rules: Vec<String>,
    /// What of the file decodes; none for a file with no readable mapping.
    pub part: Option<Bootstrap>,
    /// The key paths of what is not read.
    pub lost: Vec<String>,
    /// For each list an element was taken out of, the place in the file of each element that is left.
    places: BTreeMap<String, Vec<usize>>,
}

impl Checked {
    /// A key path of [`Checked::part`] as the file has it: a list there may lack elements that are not read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nflagSets:\n  sources: [x, {connection: nowhere, prefix: a/}]\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert_eq!(checked.written("flagSets.sources[0]"), "flagSets.sources[1]");
    /// ```
    #[must_use]
    pub fn written(&self, path: &str) -> String {
        written_places(path, &self.places)
    }
}

/// Each of `names` as it may be told ([`shown_key`]), two of them never alike: they are the keys of the checked
/// part. A name that is told whole keeps itself, another one that is cut to the same text gets a number.
fn told_apart<'a>(names: impl Iterator<Item = &'a String>) -> BTreeMap<String, String> {
    let names: BTreeSet<&String> = names.collect();
    let mut taken: BTreeSet<String> = names
        .iter()
        .filter(|name| shown_key(name) == ***name)
        .map(|name| (*name).clone())
        .collect();
    names
        .into_iter()
        .map(|name| {
            let shown = shown_key(name);
            if shown == *name {
                return (name.clone(), shown);
            }
            let mut told = shown.clone();
            let mut number = 1_usize;
            while !taken.insert(told.clone()) {
                number = number.saturating_add(1);
                told = format!("{shown} ({number})");
            }
            (name.clone(), told)
        })
        .collect()
}

/// The key paths of the fields that `faults` tell as missing.
fn refused_paths(faults: &[String]) -> Vec<String> {
    faults
        .iter()
        .filter_map(|fault| {
            let fault = fault.strip_prefix("yaml: ").unwrap_or(fault);
            let (path, what) = fault.split_once(": ")?;
            if path.contains(' ') {
                return None;
            }
            let (field, _) = what
                .strip_prefix("missing field `")
                .and_then(|rest| rest.split_once('`'))?;
            // the reader places the list of a `sentinel` block at its connection, whose own list is written
            (field != "addresses").then(|| format!("{path}.{field}"))
        })
        .collect()
}

/// Is `path` the key path `part` or below it?
fn within(path: &str, part: &str) -> bool {
    path.strip_prefix(part)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
}

/// Does `line` judge credentials by their type, of a connection whose `credentials.type` is refused?
fn reads_refused_type(line: &str, lost: &[String]) -> bool {
    line.contains("Type ")
        && lost.iter().any(|at| {
            at.strip_suffix(".type").is_some_and(|credentials| {
                credentials.ends_with(".credentials") && line.starts_with(credentials)
            })
        })
}

/// Does `line` judge a value, not only that it is written, of a setting that is refused and has a stand-in?
fn reads_refused_value(line: &str, lost: &[String]) -> bool {
    let path = line.split_once(": ").map_or(line, |(path, _)| path);
    lost.iter().any(|at| {
        (at == path && line.contains("a cluster has no database number"))
            || (line.contains("tls.enable is false")
                && at
                    .strip_suffix(".enable")
                    .is_some_and(|tls| path.strip_prefix(tls) == Some(".caBundleFile")))
    })
}

/// Is `line` of a rule that reads only which values are written together, so that it holds whatever they are?
fn of_presence(line: &str) -> bool {
    [
        "a secret takes exactly one",
        "one source only",
        "go together",
        "only without",
        "key not allowed here",
        "exactly one of key and prefix",
    ]
    .iter()
    .any(|words| line.contains(words))
}

/// Is the rule of `line` about something that is not read?
fn unjudged(line: &str, lost: &[String]) -> bool {
    let (path, what) = line.split_once(": ").unwrap_or((line, ""));
    if lost.iter().any(|at| within(path, at)) {
        return true;
    }
    let any = |part: &str| lost.iter().any(|at| within(at, part));
    let field = |name: &str| any(&format!("{path}.{name}"));
    // an element of the list itself
    let element = |list: &str| {
        lost.iter().any(|at| {
            at.strip_prefix(list)
                .and_then(|rest| rest.strip_prefix('['))
                .and_then(|rest| rest.split_once(']'))
                .is_some_and(|(_, tail)| tail.is_empty() || tail == ".role")
        })
    };
    let connection = path
        .strip_prefix("connections.")
        .map(|rest| format!("connections.{}", rest.split('.').next().unwrap_or(rest)));
    let of_connection = |name: &str| {
        connection
            .as_ref()
            .is_some_and(|c| any(&format!("{c}.{name}")))
    };
    if what.starts_with("the bootstrap file has neither") {
        return ["flags", "flagSets"]
            .iter()
            .any(|block| lost.iter().any(|at| at == block))
            || element("flags.sources")
            || element("flagSets.sources");
    }
    if what.starts_with("name at least one") || what.contains("name at least one flag file") {
        return element(path);
    }
    if what.contains("at least one listener has role api") {
        return element(path);
    }
    // the layout rules name the other listener, whose refused role stands as `api`
    if let Some(other) = ["listener, ", "also bound by "]
        .iter()
        .find_map(|words| what.split_once(words))
        .and_then(|(_, rest)| rest.split_once(']'))
        && lost.iter().any(|at| *at == format!("{}].role", other.0))
    {
        return true;
    }
    if what.contains("needs addresses or sentinel") {
        return field("addresses") || field("sentinel");
    }
    if what.contains("exactly one of key and prefix") || what.contains("without a leading slash") {
        return field("key") || field("prefix");
    }
    if what.starts_with("same connection and prefix") {
        return field("connection") || field("key") || field("prefix");
    }
    if what.contains("lookupTimeout") && of_connection("lookupTimeout") {
        return true;
    }
    if path.contains(".credentials.") && of_connection("credentials.type") {
        return true;
    }
    if let Some(name) = what
        .strip_prefix("connection \"")
        .and_then(|rest| rest.split_once('"'))
        .map(|(name, _)| name)
        && what.ends_with("sets no bucket")
    {
        return any(&format!("connections.{name}.bucket"));
    }
    if what.contains("flagFiles") {
        return of_connection("flagFiles");
    }
    what.starts_with("required value missing") && any(path)
}
