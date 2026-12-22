//! Per-section rules of the bootstrap file that semaphore's validator applies (`validate.go`, `validate_default.go`,
//! `validate_rules.go`, `server_settings.go`). Each rule names the key path semaphore reports.

use std::collections::HashMap;
use std::time;

use serde::Deserialize;
use serde::de::{Deserializer, Error, Visitor};

use crate::bootstrap::{
    Bootstrap, Connection, Credentials, CredentialsKind, DefaultFlagSet, Exporter, FileConnection,
    FlagEntry, Role, S3Connection, Secret, ValkeyConnection,
};
use crate::error::ConfigError;
use crate::scalar::{ByteSize, Duration};

/// The fewest and most attempts of an AWS client (`retry.maxAttempts`, `min=1,max=20`).
const MIN_ATTEMPTS: i64 = 1;
const MAX_ATTEMPTS: i64 = 20;

/// The smallest cache size, shard count, overdue limit, id length and breaker threshold of `segments`.
const MIN_SEGMENT_COUNT: i64 = 1;

/// The range of a Valkey `timeouts.io` (`redisproto.MinConnWriteTimeout`, `MaxConnWriteTimeout`).
const MIN_IO_TIMEOUT: time::Duration = time::Duration::from_secs(1);
const MAX_IO_TIMEOUT: time::Duration = time::Duration::from_secs(60);

/// The default of `lookupTimeout` (`lookupTimeoutOf`).
const DEFAULT_LOOKUP_TIMEOUT: time::Duration = time::Duration::from_millis(100);

/// The most `retry.attempts` and the longest `retry.backoff` of a store connection (`StoreRetry`).
const MAX_STORE_ATTEMPTS: i64 = 10;
const MAX_STORE_BACKOFF: time::Duration = time::Duration::from_secs(10);

/// The largest `server.evaluation.maxBodySize` (16 MiB) and the longest shutdown delay (`server_settings.go`).
const MAX_BODY_BYTES: u64 = 16 * 1024 * 1024;
const MAX_SHUTDOWN: time::Duration = time::Duration::from_secs(600);

/// The longest key of a Valkey flag file (`storekit.MaxCloudKeyBytes`).
const MAX_KEY_BYTES: usize = 1024;

/// The bounds of an exporter entry (`Exporter` and `ExporterRetry` tags of `exporter.go`).
const MIN_FLUSH_INTERVAL: time::Duration = time::Duration::from_millis(100);
const MAX_BLOCK_TIMEOUT: time::Duration = time::Duration::from_secs(10);
const MAX_DRAIN_TIMEOUT: time::Duration = time::Duration::from_secs(600);
const MAX_EXPORTER_BACKOFF: time::Duration = time::Duration::from_secs(600);
const MAX_EXPORTER_ELAPSED: time::Duration = time::Duration::from_secs(3600);
const MAX_BATCH_BYTES: u64 = 1024 * 1024 * 1024;

const MISSING: &str = "required value missing";

fn invalid(path: impl Into<String>, reason: impl Into<String>) -> ConfigError {
    ConfigError::invalid(path, reason)
}

/// A size written as a YAML string (`"64KiB"`); a bare number is refused (semaphore `ErrInvalidByteSize`).
///
/// # Errors
/// The deserializer's error for a number, a boolean or a text that is not a size.
pub fn strict_size<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ByteSize>, D::Error> {
    struct Text;
    impl Visitor<'_> for Text {
        type Value = Option<ByteSize>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a size written as a string such as \"64KiB\"")
        }
        fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
            value.parse().map(Some).map_err(E::custom)
        }
        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    deserializer.deserialize_any(Text)
}

/// A text written as a YAML string: semaphore's reader does not turn a number or a boolean into one (`tagMatches`).
///
/// # Errors
/// The deserializer's error for a number, a boolean or anything that is not a string.
pub fn strict_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    struct Text;
    impl Visitor<'_> for Text {
        type Value = String;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string")
        }
        fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(value.to_owned())
        }
    }
    deserializer.deserialize_any(Text)
}

/// [`strict_string`] for a key that may be absent or null.
///
/// # Errors
/// The deserializer's error for a number, a boolean or anything that is not a string.
pub fn strict_opt_string<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    struct Text;
    impl Visitor<'_> for Text {
        type Value = Option<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string")
        }
        fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_owned()))
        }
        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    deserializer.deserialize_any(Text)
}

/// `startup` of a connection that has no start-up check (`decode.go` `refuseKey`): only the text `skip` is taken, as it
/// changes nothing; `null`, the empty text and every other value are refused.
///
/// # Errors
/// The deserializer's error for anything but the text `skip`.
pub fn skip_only<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<crate::bootstrap::Startup>, D::Error> {
    struct Skip;
    impl Visitor<'_> for Skip {
        type Value = Option<crate::bootstrap::Startup>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("the text skip")
        }
        fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
            if value == "skip" {
                return Ok(Some(crate::bootstrap::Startup::Skip));
            }
            Err(E::custom(
                "unknown key: startup: wait is not supported for connections of this type: only valkey and redis connections take it",
            ))
        }
    }
    deserializer.deserialize_any(Skip)
}

/// An `int32` key read as semaphore's YAML reader reads it: a whole or fractional number that fits, the fraction cut
/// off (`2.0` and `1.5` load), `null` unset; text, booleans and out-of-range values are errors.
///
/// # Errors
/// The deserializer's error for a value that is not a number that fits an `i32`.
pub fn truncating_opt_i32<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<i32>, D::Error> {
    struct Number;
    impl Visitor<'_> for Number {
        type Value = Option<i32>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a 32-bit integer")
        }
        fn visit_i64<E: Error>(self, value: i64) -> Result<Self::Value, E> {
            i32::try_from(value)
                .map(Some)
                .map_err(|_| E::custom("out of range"))
        }
        fn visit_u64<E: Error>(self, value: u64) -> Result<Self::Value, E> {
            i32::try_from(value)
                .map(Some)
                .map_err(|_| E::custom("out of range"))
        }
        fn visit_f64<E: Error>(self, value: f64) -> Result<Self::Value, E> {
            format!("{:.0}", value.trunc())
                .parse::<i32>()
                .map(Some)
                .map_err(|_| E::custom("out of range"))
        }
        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    deserializer.deserialize_any(Number)
}

/// A list of texts written as YAML strings; `null` is an empty list.
///
/// # Errors
/// The deserializer's error for an item that is not a string.
pub fn strict_string_list<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    let items: Option<Vec<StrictText>> = Option::deserialize(deserializer)?;
    Ok(items.unwrap_or_default().into_iter().map(|t| t.0).collect())
}

/// A map of texts written as YAML strings; `null` is an empty map.
///
/// # Errors
/// The deserializer's error for a value that is not a string.
pub fn strict_string_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<std::collections::BTreeMap<String, String>, D::Error> {
    let items: Option<std::collections::BTreeMap<String, NullableText>> =
        Option::deserialize(deserializer)?;
    Ok(items
        .unwrap_or_default()
        .into_iter()
        .map(|(k, v)| (k, v.0))
        .collect())
}

/// A map value: a string, or `null` for the empty string.
struct NullableText(String);

impl<'de> Deserialize<'de> for NullableText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        strict_opt_string(deserializer).map(|t| Self(t.unwrap_or_default()))
    }
}

struct StrictText(String);

impl<'de> Deserialize<'de> for StrictText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        strict_string(deserializer).map(Self)
    }
}

/// A section or list that may be written as `null`, which semaphore's reader takes as unset.
///
/// # Errors
/// The deserializer's error for a value of another type.
pub fn null_default<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    T: serde::Deserialize<'de> + Default,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}

fn filled(text: Option<&str>) -> bool {
    text.is_some_and(|t| !t.trim().is_empty())
}

impl Secret {
    /// `isSet` of a secret: one of its sources has a value.
    fn filled(&self) -> bool {
        [&self.from_env, &self.from_env_b64, &self.from_file]
            .iter()
            .any(|v| v.as_deref().is_some_and(|s| !s.is_empty()))
    }
}

/// `httpURL` (`validate.go`): an absolute http or https URL with a host and without credentials.
fn http_url(path: &str, value: &str, errs: &mut Vec<ConfigError>) {
    if value.is_empty() {
        return;
    }
    let lower = value.to_ascii_lowercase();
    let Some(rest) = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"))
    else {
        errs.push(invalid(path, "expected an http or https URL"));
        return;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        errs.push(invalid(
            path,
            "credentials in the URL are not allowed, use a secret reference",
        ));
        return;
    }
    let host_ok = match authority.rsplit_once(':') {
        Some((host, port)) if !authority.ends_with(']') => {
            !host.is_empty() && port.chars().all(|c| c.is_ascii_digit())
        }
        _ => !authority.is_empty(),
    };
    if !host_ok || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        errs.push(invalid(path, "expected an http or https URL"));
    }
}

fn require(path: String, present: bool, errs: &mut Vec<ConfigError>) {
    if !present {
        errs.push(invalid(path, MISSING));
    }
}

fn check_secret(path: &str, secret: &Secret, errs: &mut Vec<ConfigError>) {
    if let Err(err) = secret.check(path) {
        errs.push(err);
    }
}

/// `credentials` (`validate.go`): the keys a type allows and requires, and one source for each secret.
fn credentials(base: &str, cred: &Credentials, errs: &mut Vec<ConfigError>) {
    let kind = cred.kind.unwrap_or(CredentialsKind::Chain);
    let (allowed, required): (&[&str], &[&str]) = match kind {
        CredentialsKind::Chain => (&[], &[]),
        CredentialsKind::Static => (
            &["accessKeyId", "secretAccessKey", "sessionToken"],
            &["accessKeyId", "secretAccessKey"],
        ),
        CredentialsKind::AssumeRole => (&["roleArn", "sessionName", "externalId"], &["roleArn"]),
        CredentialsKind::WebIdentity => (
            &["roleArn", "tokenFile", "sessionName"],
            &["roleArn", "tokenFile"],
        ),
    };
    let kind_name = match kind {
        CredentialsKind::Chain => "chain",
        CredentialsKind::Static => "static",
        CredentialsKind::AssumeRole => "assumeRole",
        CredentialsKind::WebIdentity => "webIdentity",
    };
    let secrets = [
        ("accessKeyId", cred.access_key_id.as_ref()),
        ("secretAccessKey", cred.secret_access_key.as_ref()),
        ("sessionToken", cred.session_token.as_ref()),
        ("externalId", cred.external_id.as_ref()),
    ];
    let texts = [
        ("roleArn", cred.role_arn.as_deref()),
        ("sessionName", cred.session_name.as_deref()),
        ("tokenFile", cred.token_file.as_deref()),
    ];
    for (key, secret) in secrets {
        if secret.is_some() && !allowed.contains(&key) {
            errs.push(invalid(
                format!("{base}.{key}"),
                format!("key not allowed here: not valid for Type {kind_name:?}"),
            ));
        }
    }
    for (key, text) in texts {
        if text.is_some() && !allowed.contains(&key) {
            errs.push(invalid(
                format!("{base}.{key}"),
                format!("key not allowed here: not valid for Type {kind_name:?}"),
            ));
        }
    }
    for key in required {
        let set = secrets
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, s)| s.is_some_and(Secret::filled))
            .or_else(|| {
                texts
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, t)| filled(*t))
            })
            .unwrap_or(false);
        require(format!("{base}.{key}"), set, errs);
    }
    for (key, secret) in secrets {
        if let Some(secret) = secret
            && allowed.contains(&key)
        {
            check_secret(&format!("{base}.{key}"), secret, errs);
        }
    }
}

fn s3(name: &str, conn: &S3Connection, errs: &mut Vec<ConfigError>) {
    let base = format!("connections.{name}");
    if let Some(cred) = &conn.credentials {
        credentials(&format!("{base}.credentials"), cred, errs);
    }
    http_url(
        &format!("{base}.endpoint"),
        conn.endpoint.as_deref().unwrap_or(""),
        errs,
    );
    require(
        format!("{base}.region"),
        !conn.region.trim().is_empty(),
        errs,
    );
    if let Some(attempts) = conn.retry.and_then(|r| r.max_attempts)
        && !(MIN_ATTEMPTS..=MAX_ATTEMPTS).contains(&attempts)
    {
        errs.push(invalid(
            format!("{base}.retry.maxAttempts"),
            "invalid value: expected an integer from 1 to 20",
        ));
    }
}

fn file(name: &str, conn: &FileConnection, errs: &mut Vec<ConfigError>) {
    require(
        format!("connections.{name}.path"),
        filled(conn.path.as_deref()),
        errs,
    );
}

/// `hostport` of the validator library with `nospace` and `excludes=@`: a host or IP, a port from 1 to 65535.
fn address_problem(address: &str) -> Option<&'static str> {
    if address.chars().any(char::is_whitespace) {
        return Some("expected no white space");
    }
    if address.contains('@') {
        return Some("credentials in the address are not allowed");
    }
    let ok = address.rsplit_once(':').is_some_and(|(host, port)| {
        !host.is_empty()
            && !port.starts_with('+')
            && port.parse::<u16>().is_ok_and(|p| p > 0)
            && port.chars().all(|c| c.is_ascii_digit())
    });
    (!ok).then_some("expected host:port")
}

fn duplicates<'a>(
    path: &str,
    items: impl Iterator<Item = &'a str>,
    same: &str,
    skip_empty: bool,
    errs: &mut Vec<ConfigError>,
) {
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for (index, item) in items.enumerate() {
        if let Some(first) = seen.get(item)
            && !(skip_empty && item.is_empty())
        {
            errs.push(invalid(
                format!("{path}[{index}]"),
                format!("duplicate name: same {same}[{first}]"),
            ));
        }
        seen.insert(item, index);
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

fn valkey(name: &str, conn: &ValkeyConnection, errs: &mut Vec<ConfigError>) {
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
    let lookup = conn
        .lookup_timeout
        .map_or(DEFAULT_LOOKUP_TIMEOUT, Duration::get);
    if let Some(io) = conn.timeouts.and_then(|t| t.io).map(Duration::get) {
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
    if let Some(retry) = conn.retry {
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
    for (index, file) in conn.flag_files.iter().enumerate() {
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
        conn.flag_files.iter().map(|f| f.key.as_str()),
        "key as flagFiles",
        true,
        errs,
    );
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

/// `cloudKeyJSON`: a clean relative key (`storekit.ValidCloudKey`) that ends in `.json`.
fn clean_json_key(key: &str) -> bool {
    clean_key(key) && key.to_ascii_lowercase().ends_with(".json")
}

fn clean_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY_BYTES
        && !key.starts_with('/')
        && !key.ends_with('.')
        && !key.contains("..")
        && !key.contains("//")
        && !key.chars().any(char::is_control)
}

/// The `flags` section (`validate_default.go`: `defaultFlagSet`, `flagEntries`).
fn default_flag_set(set: &DefaultFlagSet, errs: &mut Vec<ConfigError>) {
    if set.sources.is_empty() {
        errs.push(invalid(
            "flags.sources",
            "required value missing: name at least one flag file or prefix",
        ));
    }
    flag_entries("flags.sources", &set.sources, true, errs);
    flag_entries("flags.segments", &set.segments, false, errs);
    let mut seen: Vec<&str> = Vec::new();
    for (index, key) in set.api_keys.iter().enumerate() {
        let path = format!("flags.apiKeys[{index}]");
        let text = key.expose();
        if text.trim().is_empty() {
            errs.push(invalid(path, "invalid value: an API key is not empty"));
            continue;
        }
        if let Some(first) = seen.iter().position(|k| *k == text) {
            errs.push(invalid(
                path,
                format!("duplicate key: the same API key as flags.apiKeys[{first}]"),
            ));
        }
        seen.push(text);
    }
}

fn flag_entries(path: &str, entries: &[FlagEntry], toml: bool, errs: &mut Vec<ConfigError>) {
    for (index, entry) in entries.iter().enumerate() {
        let base = format!("{path}[{index}]");
        let key = entry.key.as_deref().unwrap_or("");
        let prefix = entry.prefix.as_deref().unwrap_or("");
        if key.is_empty() == prefix.is_empty() {
            errs.push(invalid(
                &base,
                "invalid value: set exactly one of key and prefix",
            ));
        }
        if !key.is_empty() && !flag_key_extension(key, toml) {
            let formats = if toml {
                ".yaml, .yml, .json or .toml"
            } else {
                ".yaml, .yml or .json"
            };
            errs.push(invalid(
                format!("{base}.key"),
                format!("invalid value: expected a file the relay reads: {formats}"),
            ));
        }
        for text in [key, prefix] {
            if text.starts_with('/') || text.contains('\0') || text.contains("..") {
                errs.push(invalid(
                    &base,
                    "invalid value: expected a key without a leading slash and without ..",
                ));
            }
        }
    }
}

fn flag_key_extension(key: &str, toml: bool) -> bool {
    let ext = key
        .rfind('.')
        .map_or(String::new(), |dot| key[dot..].to_ascii_lowercase());
    match ext.as_str() {
        ".yaml" | ".yml" | ".json" => true,
        ".toml" => toml,
        _ => false,
    }
}

/// `plainPort`: digits only, no sign, no leading zero.
fn plain_port(port: &str) -> bool {
    !port.is_empty()
        && port.chars().all(|c| c.is_ascii_digit())
        && (port == "0" || !port.starts_with('0'))
}

/// `address` and `serveLayout` (`validate.go`): `host:port`, names and addresses unique, port 1 to 65535, one listener for
/// each role and no api and ops listener that cannot both bind. Semaphore skips the layout rules only for a tool that
/// reads the file and never serves, which semaffore has none of.
fn listeners(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    let mut names: HashMap<&str, usize> = HashMap::new();
    let mut addresses: HashMap<&str, usize> = HashMap::new();
    let mut api = false;
    for (index, listener) in boot.server.listeners.iter().enumerate() {
        let base = format!("server.listeners[{index}]");
        if let Some(first) = names.get(listener.name.as_str()) {
            errs.push(invalid(
                format!("{base}.name"),
                format!("duplicate name: same name as server.listeners[{first}]"),
            ));
        }
        names.insert(&listener.name, index);
        let address = listener.address.as_deref().unwrap_or("");
        let port = address.rsplit_once(':').map(|(_, p)| p);
        let ok = port.is_some_and(|p| plain_port(p) && p.parse::<u16>().is_ok());
        api |= listener.role.unwrap_or(Role::Api) == Role::Api;
        if !ok {
            errs.push(invalid(
                format!("{base}.address"),
                "invalid value: expected host:port such as :1031",
            ));
            continue;
        }
        if let Some(first) = addresses.get(address) {
            errs.push(invalid(
                format!("{base}.address"),
                format!("duplicate name: same address as server.listeners[{first}]"),
            ));
        }
        addresses.insert(address, index);
    }
    if !boot.server.listeners.is_empty() && !api {
        errs.push(invalid(
            "server.listeners",
            "required value missing: at least one listener has role api",
        ));
    }
    serve_layout(boot, errs);
}

fn host_and_port(address: &str) -> Option<(&str, &str)> {
    let (host, port) = address.rsplit_once(':')?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    Some((host, port))
}

/// `serveLayout`: a port 0, a second listener of one role, and an api and ops listener that cannot both bind.
fn serve_layout(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    let mut roles: HashMap<Role, (usize, &str)> = HashMap::new();
    for (index, listener) in boot.server.listeners.iter().enumerate() {
        let base = format!("server.listeners[{index}]");
        let address = listener.address.as_deref().unwrap_or("");
        let Some((_, port)) = host_and_port(address) else {
            continue;
        };
        if port.parse::<u32>() == Ok(0) {
            errs.push(invalid(
                format!("{base}.address"),
                "invalid value: the port must be between 1 and 65535",
            ));
        }
        let role = listener.role.unwrap_or(Role::Api);
        if let Some((first, _)) = roles.get(&role) {
            let name = match role {
                Role::Api => "api",
                Role::Ops => "ops",
            };
            errs.push(invalid(
                format!("{base}.role"),
                format!(
                    "invalid value: the relay serves one {name} listener, server.listeners[{first}] is one"
                ),
            ));
            continue;
        }
        roles.insert(role, (index, address));
    }
    let (Some(&(api, api_address)), Some(&(ops, ops_address))) =
        (roles.get(&Role::Api), roles.get(&Role::Ops))
    else {
        return;
    };
    let (Some((api_host, api_port)), Some((ops_host, ops_port))) =
        (host_and_port(api_address), host_and_port(ops_address))
    else {
        return;
    };
    if api_port != ops_port || api_address == ops_address {
        return;
    }
    if covers(api_host, ops_host) || covers(ops_host, api_host) {
        errs.push(invalid(
            format!("server.listeners[{ops}].address"),
            format!(
                "invalid value: the port is also bound by server.listeners[{api}] and one of the two hosts is a wildcard: both can not be bound (checked conservatively, \"::\" covers IPv4 too)"
            ),
        ));
    }
}

/// `covers`: `""` and `::` cover every host, `0.0.0.0` the IPv4 addresses and the names (which may resolve to one).
fn covers(wide: &str, other: &str) -> bool {
    match wide {
        "" | "::" => true,
        "0.0.0.0" => other
            .parse::<std::net::IpAddr>()
            .map_or(true, |ip| match ip {
                std::net::IpAddr::V4(_) => true,
                std::net::IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some(),
            }),
        _ => false,
    }
}

/// `metricsRule`: the cap of the segment labels is not negative, and it needs the series it caps.
fn metrics(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    let Some(metrics) = &boot.observability.metrics else {
        return;
    };
    match metrics.max_segment_labels {
        Some(n) if n < 0 => errs.push(invalid(
            "observability.metrics.maxSegmentLabels",
            "invalid value: expected at least 1",
        )),
        Some(n) if n > 0 && !metrics.per_segment_labels => errs.push(invalid(
            "observability.metrics.maxSegmentLabels",
            "invalid value: needs observability.metrics.perSegmentLabels: true",
        )),
        _ => {}
    }
}

/// `exporter` and `usageStoreExporter` (`validate_refs.go`) for the valkey kind: the connection is named and the
/// exporter takes usage records only.
fn exporters(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    for (name, exporter) in &boot.exporters {
        let path = format!("exporters.{name}");
        if exporter.connection.as_deref().is_none_or(str::is_empty) {
            errs.push(invalid(
                format!("{path}.connection"),
                format!("{MISSING}: name a connection of type valkey"),
            ));
        }
        if exporter.event_type.as_deref() != Some("usage") {
            errs.push(invalid(
                format!("{path}.eventType"),
                "a valkey exporter takes usage records only: set eventType: usage",
            ));
        }
        exporter_bounds(exporter, &path, errs);
    }
}

fn exporter_bounds(exporter: &Exporter, path: &str, errs: &mut Vec<ConfigError>) {
    if exporter.roll_up.is_some() {
        errs.push(invalid(
            format!("{path}.rollUp"),
            "key not allowed here: not valid for Kind \"valkey\"",
        ));
    }
    if exporter
        .flush_interval
        .is_some_and(|d| d.get() < MIN_FLUSH_INTERVAL)
    {
        errs.push(invalid(
            format!("{path}.flushInterval"),
            "invalid value: expected a duration of at least 100ms",
        ));
    }
    if exporter.max_event_in_memory.is_some_and(|n| n < 1) {
        errs.push(invalid(
            format!("{path}.maxEventInMemory"),
            "invalid value: expected at least 1",
        ));
    }
    if exporter
        .max_bytes
        .is_some_and(|b| b.bytes() > MAX_BATCH_BYTES)
    {
        errs.push(invalid(
            format!("{path}.maxBytes"),
            "invalid value: expected at most 1GiB",
        ));
    }
    for (key, value, max) in [
        ("blockTimeout", exporter.block_timeout, MAX_BLOCK_TIMEOUT),
        ("drainTimeout", exporter.drain_timeout, MAX_DRAIN_TIMEOUT),
    ] {
        if value.is_some_and(|d| d.get() > max) {
            errs.push(invalid(
                format!("{path}.{key}"),
                format!(
                    "invalid value: expected a duration of at most {}s",
                    max.as_secs()
                ),
            ));
        }
    }
    let Some(retry) = exporter.retry else {
        return;
    };
    if retry
        .max_attempts
        .is_some_and(|n| !(MIN_ATTEMPTS..=MAX_ATTEMPTS).contains(&n))
    {
        errs.push(invalid(
            format!("{path}.retry.maxAttempts"),
            "invalid value: expected an integer from 1 to 20",
        ));
    }
    if let (Some(initial), Some(cap)) = (retry.initial_backoff, retry.max_backoff)
        && initial.get() > cap.get()
    {
        errs.push(invalid(
            format!("{path}.retry.initialBackoff"),
            "invalid value: expected at most maxBackoff",
        ));
    }
    for (key, value, max) in [
        (
            "initialBackoff",
            retry.initial_backoff,
            MAX_EXPORTER_BACKOFF,
        ),
        ("maxBackoff", retry.max_backoff, MAX_EXPORTER_BACKOFF),
        ("maxElapsed", retry.max_elapsed, MAX_EXPORTER_ELAPSED),
    ] {
        if value.is_some_and(|d| d.get() > max) {
            errs.push(invalid(
                format!("{path}.retry.{key}"),
                format!(
                    "invalid value: expected a duration of at most {}s",
                    max.as_secs()
                ),
            ));
        }
    }
}

/// `segments`: the minimums of the cache and of the resolver (`flagspec.LRUSettings.Problems`, the `min=1` tags of
/// `bootstrap.Segments`).
fn segments(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    let Some(section) = &boot.segments else {
        return;
    };
    if let Some(lru) = &section.lru {
        for (key, value) in [("maxEntries", lru.max_entries), ("shards", lru.shards)] {
            if value.is_some_and(|v| v < MIN_SEGMENT_COUNT) {
                errs.push(invalid(
                    format!("segments.lru.{key}"),
                    "invalid value: must be at least 1",
                ));
            }
        }
    }
    let Some(resolver) = &section.resolver else {
        return;
    };
    let counts = [
        ("maxOverdue", resolver.max_overdue),
        ("maxIdBytes", resolver.max_id_bytes),
        (
            "default.breakerFailures",
            resolver.default.and_then(|d| d.breaker_failures),
        ),
    ];
    for (key, value) in counts {
        if value.is_some_and(|v| v < MIN_SEGMENT_COUNT) {
            errs.push(invalid(
                format!("segments.resolver.{key}"),
                "invalid value: expected at least 1",
            ));
        }
    }
}

/// `shutdown` and the evaluation endpoint limits (`server_settings.go`).
fn server_limits(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    if let Some(shutdown) = &boot.server.shutdown {
        if shutdown.drain_delay.is_some_and(|d| d.get() > MAX_SHUTDOWN) {
            errs.push(invalid(
                "server.shutdown.drainDelay",
                "invalid value: expected at most 10m0s",
            ));
        }
        if shutdown.timeout.is_some_and(|d| d.get() > MAX_SHUTDOWN) {
            errs.push(invalid(
                "server.shutdown.timeout",
                "invalid value: expected at most 10m0s",
            ));
        }
    }
    if let Some(size) = boot
        .server
        .evaluation
        .and_then(|e| e.max_body_size)
        .map(ByteSize::bytes)
        && !(1..=MAX_BODY_BYTES).contains(&size)
    {
        errs.push(invalid(
            "server.evaluation.maxBodySize",
            "invalid value: expected a size from one byte up to 16MiB, such as \"64KiB\"",
        ));
    }
}

impl Bootstrap {
    /// The sections that are checked by value, after the typed read.
    pub(crate) fn validate_sections(&self, errs: &mut Vec<ConfigError>) {
        for (name, connection) in &self.connections {
            match connection {
                Connection::S3(conn) => s3(name, conn, errs),
                Connection::Valkey(conn) => valkey(name, conn, errs),
                Connection::File(conn) => file(name, conn, errs),
                Connection::Unsupported => {}
            }
        }
        if let Some(flags) = &self.flags {
            default_flag_set(flags, errs);
        }
        listeners(self, errs);
        server_limits(self, errs);
        segments(self, errs);
        metrics(self, errs);
        exporters(self, errs);
    }
}
