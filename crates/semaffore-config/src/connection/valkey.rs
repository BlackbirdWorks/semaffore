//! The `valkey` connection: its settings and every rule of the bootstrap file about them.

use crate::Told;
use std::time;

use serde::Deserialize;
use yaml_serde::Value;

use super::{ClientBlock, Serves, valkey_options};
use crate::bootstrap::{
    Pipelining, RedisFlagFile, Secret, Startup, StoreRetry, StoreSentinel, StoreTls, ValkeyTimeouts,
};
use crate::error::ConfigError;
use crate::rules::{MISSING, SourceEntry, address_problem, clean_json_key, duplicates, invalid};
use crate::scalar::Duration;

/// The range of a Valkey `timeouts.io` (`redisproto.MinConnWriteTimeout`, `MaxConnWriteTimeout`).
const MIN_IO_TIMEOUT: time::Duration = time::Duration::from_secs(1);
const MAX_IO_TIMEOUT: time::Duration = time::Duration::from_secs(60);
/// The default of `lookupTimeout` (`lookupTimeoutOf`).
const DEFAULT_LOOKUP_TIMEOUT: time::Duration = time::Duration::from_millis(100);
/// The most `retry.attempts` and the longest `retry.backoff` of a store connection (`StoreRetry`).
const MAX_STORE_ATTEMPTS: i64 = 10;
const MAX_STORE_BACKOFF: time::Duration = time::Duration::from_secs(10);

/// The longest Valkey key or prefix that the store reads (`maxRedisKeyBytes`).
const MAX_VALKEY_KEY_BYTES: usize = 1024;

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
    #[serde(default, deserialize_with = "crate::rules::startup_mode")]
    pub startup: Option<Startup>,
    /// More client options, as semaphore documents them.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub client: ClientBlock,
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

/// The options of valkey-go that semaphore refuses in a `client` block because the connection has a setting of its own
/// for them, the credentials first, each with semaphore's reason (`valkeydial.ClientPolicy`).
const OWN_SETTINGS: [(&str, &str); 10] = [
    ("Username", "use username"),
    ("Password", SECRET_INLINE),
    ("AuthCredentialsFn", SECRET_INLINE),
    ("TLSConfig", "use tls"),
    ("DisableRetry", "use retry"),
    (
        "RetryDelay",
        "the relay bounds the retry of a server that is loading",
    ),
    (
        "DisableCache",
        "the relay presets it: it reads the server state, never a cached value",
    ),
    ("AlwaysPipelining", "use pipelining"),
    ("BlockingPipeline", "use blockingPipeline"),
    ("ConnWriteTimeout", "use timeouts.io"),
];

const SECRET_INLINE: &str = "a secret is never written inline: use password (a secret reference)";

/// Is the key of a Valkey `client` block one about the topology: an option that semaphore refuses there because it
/// changes which node is asked? valkey-go takes each under its name or the name with a small first letter.
fn topology_key(key: &str) -> bool {
    [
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

/// `min=0` of `db` and `blockingPipeline`.
fn non_negative(base: &str, conn: &ValkeyConnection, errs: &mut Vec<ConfigError>) {
    for (key, value) in [
        ("db", conn.db),
        ("blockingPipeline", conn.blocking_pipeline),
    ] {
        if value.is_some_and(|v| v < 0) {
            errs.push(invalid(
                format!("{base}.{key}"),
                "invalid value: expected at least 0",
            ));
        }
    }
}

fn given(value: Option<i64>) -> bool {
    value.is_some_and(|n| n != 0)
}

impl ValkeyConnection {
    /// Segment lookups are made of it and usage counts are written to it; no flag source reads through it yet.
    pub(super) const SERVES: Serves = Serves { flags: false };

    /// The checks made with the name of the connection, before the sections are looked at.
    pub(super) fn check_declared(
        &self,
        name: Told<'_>,
        errs: &mut Vec<ConfigError>,
        refused: &mut Vec<ConfigError>,
    ) {
        if self.sentinel.is_some() {
            refused.push(ConfigError::not_supported(format!(
                "connections.{name}.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses)"
            )));
        }
        for key in self.client.keys().filter(|key| topology_key(key)) {
            refused.push(ConfigError::not_supported(format!(
                "connections.{name}.client.{} (the GLIDE client finds and follows the topology itself)",
                // an option of the client library, so no user's text
                Told::accepted(key)
            )));
        }
        self.check_own_settings(name, errs);
        valkey_options::check(
            &format!("connections.{name}.client"),
            self.client
                .iter()
                .map(|(key, value)| (self.client.place(key), key.as_str(), value)),
            &self.client,
            errs,
        );
        self.check_dialer_timeout(name, errs);
        if self.addresses.is_empty() && self.sentinel.is_none() {
            errs.push(ConfigError::invalid(
                format!("connections.{name}"),
                "a valkey connection needs addresses or sentinel",
            ));
        }
        if let Some(password) = &self.password
            && let Err(err) = password.check(&format!("connections.{name}.password"))
        {
            errs.push(err);
        }
    }

    /// The options of the client block that the connection has settings of its own for.
    fn check_own_settings(&self, name: Told<'_>, errs: &mut Vec<ConfigError>) {
        for key in self.client.keys() {
            if let Some((_, reason)) = OWN_SETTINGS
                .iter()
                .find(|(option, _)| option.eq_ignore_ascii_case(key))
            {
                errs.push(ConfigError::invalid(
                    format!("connections.{name}.client.{}", Told::accepted(key)),
                    *reason,
                ));
            }
        }
    }

    /// `Dialer.Timeout` is written as a mapping in the block.
    fn check_dialer_timeout(&self, name: Told<'_>, errs: &mut Vec<ConfigError>) {
        let dialers = self
            .client
            .iter()
            .filter_map(|(dialer, value)| Some((dialer, value.as_mapping()?)))
            .filter(|(dialer, _)| dialer.eq_ignore_ascii_case("Dialer"));
        for (dialer, options) in dialers {
            for key in options
                .keys()
                .filter_map(Value::as_str)
                .filter(|key| key.eq_ignore_ascii_case("Timeout"))
            {
                // both are options of the client library, however their letters are cased
                let (block, refused) = (Told::accepted(dialer), Told::accepted(key));
                errs.push(ConfigError::invalid(
                    format!("connections.{name}.client.{block}.{refused}"),
                    "use timeouts.connect",
                ));
            }
        }
    }

    pub(super) fn check(&self, name: Told<'_>, errs: &mut Vec<ConfigError>) {
        let conn = self;
        let base = format!("connections.{name}");
        for (index, address) in conn.addresses.iter().enumerate() {
            if let Some(reason) = address_problem(address) {
                errs.push(invalid(
                    format!("{base}.addresses[{index}]"),
                    format!("invalid value: {reason}"),
                ));
            }
        }
        duplicates(
            &format!("{base}.addresses"),
            conn.addresses.iter().map(String::as_str),
            "address as addresses",
            false,
            errs,
        );
        conn.io_timeout_rules(&base, errs);
        conn.retry_rules(&base, errs);
        if conn
            .key_prefix
            .as_deref()
            .is_some_and(|p| p.chars().any(char::is_whitespace))
        {
            errs.push(invalid(
                format!("{base}.keyPrefix"),
                "invalid value: expected no white space",
            ));
        }
        conn.flag_file_rules(&base, errs);
        non_negative(&base, conn, errs);
        if conn.db.is_some_and(|d| d != 0) && conn.addresses.len() > 1 {
            errs.push(invalid(
                format!("{base}.db"),
                "key not allowed here: a cluster has no database number",
            ));
        }
        if conn.force_single_client && conn.addresses.len() > 1 {
            errs.push(invalid(
                format!("{base}.forceSingleClient"),
                "key not allowed here: one address only",
            ));
        }
        if let Some(tls) = &conn.tls
            && !tls.enable
            && tls.ca_bundle_file.as_deref().is_some_and(|f| !f.is_empty())
        {
            errs.push(invalid(
                format!("{base}.tls.caBundleFile"),
                "key not allowed here: tls.enable is false",
            ));
        }
    }

    fn io_timeout_rules(&self, base: &str, errs: &mut Vec<ConfigError>) {
        let lookup = self
            .lookup_timeout
            .map_or(DEFAULT_LOOKUP_TIMEOUT, Duration::get);
        if let Some(io) = self.timeouts.and_then(|t| t.io).map(Duration::get) {
            if io < MIN_IO_TIMEOUT || io > MAX_IO_TIMEOUT {
                errs.push(invalid(
                    format!("{base}.timeouts.io"),
                    "invalid value: expected a duration from 1s to 1m",
                ));
            } else if io < lookup {
                errs.push(invalid(
                    format!("{base}.timeouts.io"),
                    "invalid value: expected at least lookupTimeout: a connection deadline below it cuts healthy replies",
                ));
            }
        }
    }

    fn retry_rules(&self, base: &str, errs: &mut Vec<ConfigError>) {
        if let Some(retry) = self.retry {
            if retry
                .attempts
                .is_some_and(|a| !(0..=MAX_STORE_ATTEMPTS).contains(&a))
            {
                errs.push(invalid(
                    format!("{base}.retry.attempts"),
                    "invalid value: expected an integer from 0 to 10",
                ));
            }
            if retry.backoff.is_some_and(|b| b.get() > MAX_STORE_BACKOFF) {
                errs.push(invalid(
                    format!("{base}.retry.backoff"),
                    "invalid value: expected a duration of at most 10s",
                ));
            }
        }
    }

    fn flag_file_rules(&self, base: &str, errs: &mut Vec<ConfigError>) {
        for (index, file) in self.flag_files.iter().enumerate() {
            let path = format!("{base}.flagFiles[{index}].key");
            if file.key.is_empty() {
                errs.push(invalid(path, MISSING));
            } else if !clean_json_key(&file.key) {
                errs.push(invalid(
                    path,
                    "invalid value: expected a clean relative key that ends in .json",
                ));
            }
        }
        duplicates(
            &format!("{base}.flagFiles"),
            self.flag_files.iter().map(|f| f.key.as_str()),
            "key as flagFiles",
            true,
            errs,
        );
    }

    pub(super) fn check_source(entry: &SourceEntry<'_>, errs: &mut Vec<ConfigError>) {
        let SourceEntry {
            base, key, prefix, ..
        } = *entry;
        if key.is_some() && prefix.is_some() {
            errs.push(ConfigError::invalid(base, "set key or prefix, not both"));
        }
        if let Some(key) = key {
            valkey_key(base, key, errs);
        }
        for (field, text) in [("key", key), ("prefix", prefix)] {
            if let Some(text) = text
                && (text.len() > MAX_VALKEY_KEY_BYTES || text.chars().any(char::is_control))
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

    /// The keys of the connection that are read and not applied.
    pub(super) fn ignored_keys(&self) -> Vec<&'static str> {
        [
            (self.pipelining == Some(Pipelining::Always), "pipelining"),
            (given(self.blocking_pipeline), "blockingPipeline"),
            (!self.flag_files.is_empty(), "flagFiles"),
            // limits the flag source reads of the connection, and no flag source reads through valkey here
            (given(self.max_requests_per_second), "maxRequestsPerSecond"),
        ]
        .into_iter()
        .filter_map(|(set, key)| set.then_some(key))
        .collect()
    }

    pub(super) const fn client_block(&self) -> (&ClientBlock, &'static [&'static str]) {
        (&self.client, &[])
    }
}

/// Is `key` of a `client` block an option that the client library documents, so that it may be told?
pub(super) fn documented_option(key: &str) -> bool {
    topology_key(key)
        || OWN_SETTINGS
            .iter()
            .any(|(option, _)| option.eq_ignore_ascii_case(key))
        || valkey_options::field(key)
}
