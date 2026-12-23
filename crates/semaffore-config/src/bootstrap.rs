//! The bootstrap file, `version: 2` (port of semaphore's `internal/relay/bootstrap`), restricted to the S3 and Valkey
//! use case. Keys that semaphore knows and semaffore does not implement are ignored and listed in
//! [`Bootstrap::ignored`]; one the relay cannot run without is refused.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::de::{MapAccess, Visitor};
use yaml_serde::Value;

use crate::apikey::ApiKey;
use crate::error::ConfigError;
use crate::ignored::{IgnoredKey, Unread};
use crate::overrides::Overrides;
use crate::scalar::{ByteSize, DelayOrZero, Duration};
use crate::spanattr::{check_header_name, check_span_header};
use crate::{ANY_KEYS, ENRICHMENT};

/// The only schema version of the bootstrap file.
pub const VERSION: i64 = 2;

/// The shortest `flagSets.pollInterval` and `server.configSync.minInterval` (`MinPollInterval`).
pub const MIN_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest a request waits for a check it asked for, and so the largest `server.configSync.minInterval`
/// (`configsync.Wait`).
pub const CONFIG_SYNC_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The default `server.configSync.minInterval` (`configsync.MinInterval`).
pub const DEFAULT_CONFIG_SYNC_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest Valkey key or prefix that the store reads (`maxRedisKeyBytes`).
const MAX_VALKEY_KEY_BYTES: usize = 1024;

/// The exclusive upper bound of `flagSets.jitter` (`MaxJitterFraction`).
const MAX_JITTER: f64 = 1.0;

/// A secret reference: exactly one of an environment variable, a base64 variable or a file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Secret {
    /// Name of an environment variable.
    pub from_env: Option<String>,
    /// Name of an environment variable holding base64.
    pub from_env_b64: Option<String>,
    /// Path of a file.
    pub from_file: Option<String>,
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
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum AdminKey {
    /// A plain key.
    Plain(String),
    /// A reference.
    Secret(Secret),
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

/// An `s3` connection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct S3Connection {
    /// Credentials.
    pub credentials: Option<Credentials>,
    /// Timeouts.
    pub timeouts: Option<Timeouts>,
    /// Retry.
    pub retry: Option<Retry>,
    /// More options of the AWS client, as semaphore documents them.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub client: BTreeMap<String, Value>,
    /// Endpoint override.
    pub endpoint: Option<String>,
    /// AWS region (required).
    pub region: String,
    /// CA bundle file.
    pub ca_bundle_file: Option<String>,
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// Bucket.
    pub bucket: Option<String>,
    /// Request checksum calculation.
    pub request_checksum_calculation: Option<ChecksumMode>,
    /// Response checksum validation.
    pub response_checksum_validation: Option<ChecksumMode>,
    /// Path-style addressing.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub path_style: bool,
    /// Startup mode; only `skip` is taken (nothing to wait for).
    #[serde(default, deserialize_with = "crate::rules::skip_only")]
    pub startup: Option<Startup>,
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

/// Is the key of a Valkey `client` block one about the topology: the cluster options of valkey-go, and the options that
/// semaphore refuses there because they change which node is asked? valkey-go takes each under its name or the name
/// with a small first letter.
fn topology_key(key: &str) -> bool {
    [
        "ClusterOption",
        "ShuffleInit",
        "Standalone",
        "ReplicaOnly",
        "SendToReplicas",
        "ReplicaSelector",
        "ReadNodeSelector",
        "ForceSingleClient",
        "InitAddress",
        "Sentinel",
        "SelectDB",
    ]
    .iter()
    .any(|name| name.eq_ignore_ascii_case(key))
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

/// A `valkey` connection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct ValkeyConnection {
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// TLS.
    pub tls: Option<StoreTls>,
    /// Timeouts.
    pub timeouts: Option<ValkeyTimeouts>,
    /// Startup mode.
    pub startup: Option<Startup>,
    /// More client options, as semaphore documents them.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub client: BTreeMap<String, Value>,
    /// Puts the commands of one lookup call in one `MULTI`/`EXEC`; unset means on, as in semaphore.
    pub atomic: Option<bool>,
    /// Timeout of one lookup.
    pub lookup_timeout: Option<Duration>,
    /// Retry.
    pub retry: Option<StoreRetry>,
    /// User name.
    pub username: Option<String>,
    /// Pipelining.
    pub pipelining: Option<Pipelining>,
    /// Key prefix.
    pub key_prefix: Option<String>,
    /// Password reference.
    pub password: Option<Secret>,
    /// Flag files held in keys.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub flag_files: Vec<RedisFlagFile>,
    /// Sentinel.
    pub sentinel: Option<StoreSentinel>,
    /// Addresses `host:port`.
    #[serde(default)]
    pub addresses: Vec<String>,
    /// Database number.
    pub db: Option<i64>,
    /// Blocking pipeline size.
    pub blocking_pipeline: Option<i64>,
    /// One client only.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub force_single_client: bool,
}

/// A `file` connection: a directory that holds the flag set objects (semaphore `FileConnection`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FileConnection {
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// Root directory; object keys are resolved below it and cannot leave it.
    pub path: Option<String>,
    /// Startup mode; only `skip` is taken (nothing to wait for).
    #[serde(default, deserialize_with = "crate::rules::skip_only")]
    pub startup: Option<Startup>,
}

/// A connection of the bootstrap file, by its `type`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Connection {
    /// A local directory.
    File(FileConnection),
    /// An S3 bucket.
    S3(S3Connection),
    /// A Valkey server.
    Valkey(ValkeyConnection),
    /// A type of semaphore with no adapter here. It loads only when no flag source and no exporter uses it.
    #[serde(
        rename = "kinesis",
        alias = "sqs",
        alias = "redshift",
        alias = "http",
        alias = "github",
        alias = "gitlab",
        alias = "bitbucket",
        alias = "googleStorage",
        alias = "azureBlobStorage",
        alias = "kubernetesConfigMap",
        alias = "redis",
        alias = "mongodb",
        alias = "postgresql",
        alias = "dynamodb"
    )]
    Unsupported,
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

/// Circuit breaker tuning of the segment resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentTuning {
    /// Cooldown.
    pub breaker_cooldown: Option<Duration>,
    /// Failures that open it, 1 or more.
    pub breaker_failures: Option<i64>,
    /// No breaker.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub no_breaker: bool,
    /// Normalisation.
    pub normalize: Option<Normalize>,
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
    /// Ignored: no such endpoint here.
    #[serde(default)]
    pub in_process_evaluation: Unread,
    /// Ignored: no change streams here.
    #[serde(default)]
    pub streams: Unread,
    /// Ignored: no change streams here.
    #[serde(default)]
    pub ofrep_event_stream: Unread,
    /// Ignored: no such endpoint here.
    #[serde(default)]
    pub validate_flags: Unread,
    /// Ignored: no such endpoint here.
    #[serde(default)]
    pub collector: Unread,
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
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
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

impl Tracing {
    // Go `validator.observability`: skipPaths entries start with `/`; `otlpEndpoint` is an `http` or `https` URL with a
    // host, no user name or password (the text of the error never quotes it).
    fn validate(&self) -> Result<(), ConfigError> {
        for (index, entry) in self.skip_paths.iter().enumerate() {
            if !entry.starts_with('/') {
                return Err(ConfigError::invalid(
                    format!("observability.tracing.skipPaths[{index}]"),
                    "expected a path that starts with /, an entry ending in * is a prefix",
                ));
            }
        }
        if let Some(endpoint) = self.otlp_endpoint.as_deref().filter(|e| !e.is_empty())
            && let Some(reason) = otlp_endpoint_problem(endpoint)
        {
            return Err(ConfigError::invalid(
                "observability.tracing.otlpEndpoint",
                reason,
            ));
        }
        if let Some(attributes) = &self.span_attributes {
            attributes.validate()?;
        }
        Ok(())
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
                "exporters.{name}: {error}"
            ))),
        })
        .collect()
}

impl Bootstrap {
    /// Read and validate a bootstrap file.
    ///
    /// # Errors
    /// [`ConfigError::NotSupported`] for a setting the relay cannot run without, a YAML error for a syntax, unknown key
    /// or type problem, [`ConfigError::Invalid`] for a broken rule.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    ///
    /// let yaml = "
    /// version: 2
    /// connections:
    ///   control: {type: file, path: flags}
    /// flagSets:
    ///   sources:
    ///     - {connection: control, prefix: flagsets/}
    /// ";
    /// let bootstrap = Bootstrap::from_yaml(yaml)?;
    /// assert!(bootstrap.connections.contains_key("control"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        Self::from_yaml_with(text, &Overrides::default())
    }

    /// Read and validate a bootstrap file, with the command line flags and variables applied over it (semaphore
    /// `bootstrap.Parse`): a value from there that is refused names its source in the error.
    ///
    /// # Errors
    /// As [`Bootstrap::from_yaml`]; an overridden value that is not allowed is [`ConfigError::Invalid`].
    pub fn from_yaml_with(text: &str, overrides: &Overrides) -> Result<Self, ConfigError> {
        let empty = || ConfigError::invalid("version", "version 2 required");
        // a connection that cannot be served is told before the typed reading, which may refuse the file for something
        // else first. A tree too deep for this reading is left to the typed one, which names the unknown key as
        // semaphore does.
        let tree = ConfigError::read_bootstrap::<AnyKeys>(text);
        if let Ok(Some(AnyKeys(tree))) = &tree {
            refuse_unusable(tree)?;
        }
        let mut parsed: Self = ConfigError::read_bootstrap(text)?.ok_or_else(empty)?;
        let AnyKeys(tree) = tree?.ok_or_else(empty)?;
        let (mut errs, sources) = overrides.apply(&mut parsed);
        match parsed.validate() {
            Ok(()) => {}
            Err(ConfigError::Many(many)) => errs.extend(many),
            Err(one) => errs.push(one),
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
        parsed.ignored = IgnoredKey::collect(&tree, &parsed);
        parsed.unusable_connections = unusable_connections(&tree);
        Ok(parsed)
    }

    /// `HasFlagSources`: the file names a place to read flags from. semaphore's `Load` refuses a file without one.
    fn has_flag_sources(&self) -> bool {
        self.flag_sets
            .as_ref()
            .is_some_and(|f| !f.sources.is_empty())
            || self.flags.as_ref().is_some_and(|f| !f.sources.is_empty())
    }

    /// Every failure, in the order of the checks, as semaphore's `validate` collects them (`v.failf`).
    fn validate(&self) -> Result<(), ConfigError> {
        let mut errs: Vec<ConfigError> = Vec::new();
        if self.version != VERSION {
            errs.push(ConfigError::invalid("version", "version 2 required"));
        }
        let known = |name: &str| self.connections.contains_key(name);
        for (name, connection) in &self.connections {
            if !valid_name(name) {
                errs.push(ConfigError::invalid(
                    format!("connections.{name}"),
                    "name does not match ^[a-z][a-z0-9-]{0,62}$",
                ));
            }
            if let Connection::Valkey(valkey) = connection {
                if valkey.sentinel.is_some() {
                    return Err(ConfigError::not_supported(format!(
                        "connections.{name}.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses)"
                    )));
                }
                if let Some(key) = valkey.client.keys().find(|key| topology_key(key)) {
                    return Err(ConfigError::not_supported(format!(
                        "connections.{name}.client.{key} (the GLIDE client finds and follows the topology itself)"
                    )));
                }
                if valkey.addresses.is_empty() && valkey.sentinel.is_none() {
                    errs.push(ConfigError::invalid(
                        format!("connections.{name}"),
                        "a valkey connection needs addresses or sentinel",
                    ));
                }
                if let Some(password) = &valkey.password
                    && let Err(err) = password.check(&format!("connections.{name}.password"))
                {
                    errs.push(err);
                }
            }
        }
        let entries = self
            .flags
            .iter()
            .flat_map(|f| f.sources.iter().chain(f.segments.iter()))
            .map(|e| e.connection.as_str())
            .chain(
                self.flag_sets
                    .iter()
                    .flat_map(|f| f.sources.iter().map(|s| s.connection.as_str())),
            )
            .chain(
                self.exporters
                    .values()
                    .flat_map(|e| {
                        e.connection
                            .iter()
                            .chain(e.read_connection.iter().filter(|c| !c.is_empty()))
                    })
                    .map(String::as_str),
            );
        for connection in entries {
            if !known(connection) {
                errs.push(ConfigError::invalid(
                    "connection",
                    format!("{connection:?} is not a connection of the file"),
                ));
            }
        }
        self.validate_sections(&mut errs);
        self.validate_flag_sets(&mut errs);
        self.validate_config_sync(&mut errs);
        for (index, listener) in self.server.listeners.iter().enumerate() {
            if !valid_name(&listener.name) {
                errs.push(ConfigError::invalid(
                    format!("server.listeners[{index}].name"),
                    "name does not match ^[a-z][a-z0-9-]{0,62}$",
                ));
            }
        }
        self.validate_served_keys(&mut errs);
        for (index, key) in self.auth.admin_keys.iter().enumerate() {
            match key {
                AdminKey::Plain(text) if text.is_empty() => {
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
        ConfigError::collect(errs)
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
            // independent checks: a missing bucket and a forbidden key are both reported (semaphore `validate_refs.go`)
            if let Some(Connection::S3(s3)) = self.connections.get(&source.connection)
                && s3.bucket.as_deref().is_none_or(str::is_empty)
            {
                errs.push(ConfigError::invalid(
                    format!("{base}.connection"),
                    format!("connection {:?} sets no bucket", source.connection),
                ));
            }
            match self.connections.get(&source.connection) {
                Some(Connection::S3(_) | Connection::File(_)) if key.is_some() => {
                    errs.push(ConfigError::invalid(
                        format!("{base}.key"),
                        format!(
                            "connection {:?} is not of type http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb: use prefix",
                            source.connection
                        ),
                    ));
                }
                Some(Connection::Valkey(_)) => {
                    if key.is_some() && prefix.is_some() {
                        errs.push(ConfigError::invalid(&base, "set key or prefix, not both"));
                    }
                    if let Some(key) = key {
                        valkey_key(&base, key, errs);
                    }
                    for (field, text) in [("key", key), ("prefix", prefix)] {
                        if let Some(text) = text
                            && (text.len() > MAX_VALKEY_KEY_BYTES
                                || text.chars().any(char::is_control))
                        {
                            errs.push(ConfigError::invalid(
                                format!("{base}.{field}"),
                                format!(
                                    "expected a redis key of at most {MAX_VALKEY_KEY_BYTES} bytes and without a control character"
                                ),
                            ));
                        }
                    }
                }
                Some(Connection::S3(_) | Connection::File(_) | Connection::Unsupported) | None => {}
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
    fn validate_served_keys(&self, errs: &mut Vec<ConfigError>) {
        if let Some(tracing) = &self.observability.tracing
            && let Err(err) = tracing.validate()
        {
            match err {
                ConfigError::Many(many) => errs.extend(many),
                one @ (ConfigError::Yaml(_)
                | ConfigError::Read(_)
                | ConfigError::NotSupported { .. }
                | ConfigError::Invalid { .. }) => errs.push(one),
            }
        }
        if let Err(err) = self.refuse_unserved_server_keys() {
            errs.push(err);
        }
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

/// The key of a Valkey flag source: a flag set file, a clean relative path.
fn valkey_key(base: &str, key: &str, errs: &mut Vec<ConfigError>) {
    let lower = key.to_ascii_lowercase();
    if ![".yaml", ".yml", ".json"]
        .iter()
        .any(|e| lower.ends_with(e))
    {
        errs.push(ConfigError::invalid(
            format!("{base}.key"),
            "expected a flag set file: .yaml, .yml or .json",
        ));
    }
    if key.starts_with('/') || key.contains('\0') || key.contains("..") {
        errs.push(ConfigError::invalid(
            format!("{base}.key"),
            "expected a key without a leading slash and without ..",
        ));
    }
}

impl Bootstrap {
    /// A `server` key that semaphore serves and semaffore does not is refused by its path, never ignored: an operator who
    /// asked for a unix socket must not get a plain TCP listener. The text holds the path, never a value.
    fn refuse_unserved_server_keys(&self) -> Result<(), ConfigError> {
        let server = &self.server;
        for (set, key) in [
            (server.unix_socket_path.is_some(), "server.unixSocketPath"),
            (server.unix_socket_mode.is_some(), "server.unixSocketMode"),
        ] {
            if set {
                return Err(ConfigError::not_supported(key));
            }
        }
        for (index, listener) in server.listeners.iter().enumerate() {
            listener.validate_tls(&format!("server.listeners[{index}]"))?;
        }
        Ok(())
    }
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
    /// The protocols and the `tls` block (`validate_listener_tls.go`): `h2` is TLS (with a generated certificate when the
    /// listener gives none), `h2c` is cleartext and refuses both. The first failure is returned, never a value.
    fn validate_tls(&self, base: &str) -> Result<(), ConfigError> {
        let with_h2 = self.protocols.contains(&Protocol::H2);
        for (index, proto) in self.protocols.iter().enumerate() {
            let path = format!("{base}.protocols[{index}]");
            if let Some(first) = self.protocols.iter().position(|p| p == proto)
                && first != index
            {
                return Err(ConfigError::invalid(
                    path,
                    format!("same protocol as protocols[{first}]"),
                ));
            }
            if *proto == Protocol::H2c && (self.tls.is_some() || with_h2) {
                return Err(ConfigError::invalid(
                    path,
                    "h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)",
                ));
            }
        }
        self.tls
            .as_ref()
            .map_or(Ok(()), |tls| tls.validate(&format!("{base}.tls")))
    }
}

impl Tls {
    fn validate(&self, base: &str) -> Result<(), ConfigError> {
        let files = self.cert_file.as_deref().is_some_and(|f| !f.is_empty())
            || self.key_file.as_deref().is_some_and(|f| !f.is_empty());
        let refs = self.cert.as_ref().is_some_and(Secret::is_set)
            || self.key.as_ref().is_some_and(Secret::is_set);
        if files && refs {
            return Err(ConfigError::invalid(
                base,
                "one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate",
            ));
        }
        let cert_file = self.cert_file.as_deref().is_some_and(|f| !f.is_empty());
        let key_file = self.key_file.as_deref().is_some_and(|f| !f.is_empty());
        if cert_file != key_file {
            let missing = if cert_file { "keyFile" } else { "certFile" };
            return Err(ConfigError::invalid(
                format!("{base}.{missing}"),
                "certFile and keyFile go together",
            ));
        }
        let cert = self.cert.as_ref().is_some_and(Secret::is_set);
        let key = self.key.as_ref().is_some_and(Secret::is_set);
        if cert != key {
            let missing = if cert { "key" } else { "cert" };
            return Err(ConfigError::invalid(
                format!("{base}.{missing}"),
                "cert and key go together",
            ));
        }
        for (name, secret) in [("cert", &self.cert), ("key", &self.key)] {
            if let Some(secret) = secret {
                let path = format!("{base}.{name}");
                secret.check(&path)?;
                if secret.from_file.as_deref().is_some_and(|f| !f.is_empty()) {
                    return Err(ConfigError::invalid(
                        path,
                        "fromFile is not accepted here: use certFile and keyFile, which are read again when the files change",
                    ));
                }
            }
        }
        if let Some(self_signed) = &self.self_signed {
            if files || refs {
                return Err(ConfigError::invalid(
                    format!("{base}.selfSigned"),
                    "only without certFile, keyFile, cert and key",
                ));
            }
            self_signed.validate(&format!("{base}.selfSigned.hosts"))?;
        }
        // `applyDefaults` (`defaults.go`) turns an empty minVersion into 1.2 before the check
        if let Some(version) = self.min_version.as_deref().filter(|v| !v.is_empty())
            && !matches!(version, "1.2" | "1.3")
        {
            return Err(ConfigError::invalid(
                format!("{base}.minVersion"),
                "expected one of: 1.2, 1.3",
            ));
        }
        Ok(())
    }
}

impl SelfSigned {
    fn validate(&self, path: &str) -> Result<(), ConfigError> {
        if self.hosts.len() > MAX_SELF_SIGNED_HOSTS {
            return Err(ConfigError::invalid(
                path,
                format!("expected at most {MAX_SELF_SIGNED_HOSTS} hosts"),
            ));
        }
        for (index, host) in self.hosts.iter().enumerate() {
            if host.parse::<std::net::IpAddr>().is_err() && !valid_host_name(host) {
                return Err(ConfigError::invalid(
                    format!("{path}[{index}]"),
                    "expected a DNS name or an IP address",
                ));
            }
        }
        Ok(())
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

/// The connection types of semaphore with no adapter here: the names of [`Connection::Unsupported`].
const NOT_YET_TYPES: &[&str] = &[
    "kinesis",
    "sqs",
    "redshift",
    "http",
    "github",
    "gitlab",
    "bitbucket",
    "googleStorage",
    "azureBlobStorage",
    "kubernetesConfigMap",
    "redis",
    "mongodb",
    "postgresql",
    "dynamodb",
];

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

/// The connections of a type with no adapter here, name to type: segment definitions and flag set files can name them
/// after the start, and are refused then.
#[must_use]
fn unusable_connections(root: &Value) -> BTreeMap<String, String> {
    IgnoredKey::get(root, "connections")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter_map(|(name, connection)| {
            let kind = IgnoredKey::get(connection, "type").and_then(Value::as_str)?;
            NOT_YET_TYPES
                .contains(&kind)
                .then(|| Some((name.as_str()?.to_owned(), kind.to_owned())))
                .flatten()
        })
        .collect()
}

// A connection of a type with no adapter cannot be ignored when flags or usage counts need it: the relay would serve
// without those flags, or lose the counts, while it reports ready.
fn refuse_unusable(root: &Value) -> Result<(), ConfigError> {
    let used = used_connections(root);
    for (name, kind) in unusable_connections(root) {
        if used.contains(&name.as_str()) {
            return Err(ConfigError::not_supported(format!(
                "connections.{name}.type: {kind}"
            )));
        }
    }
    Ok(())
}
