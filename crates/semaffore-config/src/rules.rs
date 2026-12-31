//! Per-section rules of the bootstrap file that semaphore's validator applies (`validate.go`, `validate_default.go`,
//! `validate_rules.go`, `server_settings.go`). Each rule names the key path semaphore reports.

use crate::Told;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time;

use serde::Deserialize;
use serde::de::{Deserializer, Error, Visitor};
use url::{ParseError, SyntaxViolation, Url};

use crate::bootstrap::{
    Bootstrap, Credentials, CredentialsKind, DefaultFlagSet, Exporter, FlagEntry, Role, Secret,
    SegmentResolver, Segments,
};
use crate::error::ConfigError;
use crate::scalar::ByteSize;
use crate::weborigin::web_origin;

/// The fewest and most attempts of an AWS client (`retry.maxAttempts`, `min=1,max=20`).
pub(crate) const MIN_ATTEMPTS: i64 = 1;
pub(crate) const MAX_ATTEMPTS: i64 = 20;

/// The smallest cache size, shard count, overdue limit, id length and breaker threshold of `segments`.
const MIN_SEGMENT_COUNT: i64 = 1;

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

pub(crate) const MISSING: &str = "required value missing";

pub(crate) fn invalid(path: impl Into<String>, reason: impl Into<String>) -> ConfigError {
    ConfigError::invalid(path, reason)
}

/// A size written as a YAML string (`"64KiB"`); a bare number is refused, and so is a size written as non-zero that is
/// no whole byte (semaphore `ErrInvalidByteSize`).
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
            let size: ByteSize = value.parse().map_err(E::custom)?;
            if size.bytes() == 0 && value.contains(|c: char| matches!(c, '1'..='9')) {
                return Err(E::custom("invalid size: the size is below one byte"));
            }
            Ok(Some(size))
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

/// semaphore `decode.go` `retiredStartupFail`: what is told of `startup: fail`, on a connection of any type.
pub(crate) const STARTUP_FAIL: &str = "invalid value: startup: fail is gone: use startup: wait, which fails the start when the \
     connection is not reachable inside startTimeout";

/// semaphore `decode.go` `refuseKey`: what is told of `startup` on a connection of a type with no start-up check.
pub(crate) const STARTUP_NOT_SUPPORTED: &str = "unknown key: startup: wait is not supported for connections of this type: only \
     valkey and redis connections take it";

/// `startup` of a valkey or redis connection: `wait`, `skip` or the empty text; `null` is unset.
///
/// # Errors
/// The deserializer's error for any other value; `fail` is told as semaphore tells it.
pub fn startup_mode<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<crate::bootstrap::Startup>, D::Error> {
    struct Mode;
    impl Visitor<'_> for Mode {
        type Value = Option<crate::bootstrap::Startup>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("`wait` or `skip`")
        }
        fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
            match value {
                "wait" => Ok(Some(crate::bootstrap::Startup::Wait)),
                "skip" | "" => Ok(Some(crate::bootstrap::Startup::Skip)),
                "fail" => Err(E::custom(STARTUP_FAIL)),
                other => Err(E::unknown_variant(other, &["wait", "skip"])),
            }
        }
        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    deserializer.deserialize_any(Mode)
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
            Err(E::custom(match value {
                "wait" => STARTUP_NOT_SUPPORTED,
                "fail" => STARTUP_FAIL,
                _ => "invalid value, expected `skip`",
            }))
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
    strict_opt_string_list(deserializer).map(Option::unwrap_or_default)
}

/// [`strict_string_list`] that keeps a written empty list apart from none, as a slice of Go does.
pub(crate) fn strict_opt_string_list<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    let items: Option<Vec<StrictText>> = Option::deserialize(deserializer)?;
    Ok(items.map(|items| items.into_iter().map(|t| t.0).collect()))
}

/// A map of texts written as YAML strings; `null` is an empty map.
///
/// # Errors
/// The deserializer's error for a value that is not a string.
pub fn strict_string_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    let items: Option<BTreeMap<String, NullableText>> = Option::deserialize(deserializer)?;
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
    T: Deserialize<'de> + Default,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}

pub(crate) fn filled(text: Option<&str>) -> bool {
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

/// `httpURL` (`validate.go`): an absolute http or https URL with a host and without credentials. Whether it is a URL
/// is the verdict of the `url` library, which also has no http URL without a host. Gives the URL it read, `None` for
/// an empty or a refused value.
pub(crate) fn http_url(path: &str, value: &str, errs: &mut Vec<ConfigError>) -> Option<Url> {
    if value.is_empty() {
        return None;
    }
    let Some(url) = web_url(value) else {
        errs.push(invalid(path, "expected an http or https URL"));
        return None;
    };
    if names_a_user(value) {
        errs.push(invalid(
            path,
            "credentials in the URL are not allowed, use a secret reference",
        ));
        return None;
    }
    Some(url)
}

/// Whether an http or https URL holds a user part, as semaphore asks with `User != nil`. The library reports one
/// while it reads, also an empty one, which its URL then does not hold, and also one with no host after it, which is
/// no URL to it.
pub(crate) fn names_a_user(value: &str) -> bool {
    let (at, other) = (Cell::new(false), Cell::new(false));
    let note = |violation| match violation {
        SyntaxViolation::EmbeddedCredentials => at.set(true),
        SyntaxViolation::Backslash | SyntaxViolation::ExpectedDoubleSlash => other.set(true),
        _ => {}
    };
    let read = Url::options()
        .syntax_violation_callback(Some(&note))
        .parse(value);
    // Go reads no URL with a space or another letter in its user part, so of such a text with no host nothing more is
    // said
    at.get()
        && (web_url(value).is_some()
            || (read == Err(ParseError::EmptyHost)
                && !other.get()
                && value.bytes().all(|byte| byte.is_ascii_graphic())))
}

/// `value` as an http or https URL. One that the library reports a backslash in is none: it reads it as a slash, so
/// `http://a\<user>:<password>@h` would be host `a` with the password in its path.
pub(crate) fn web_url(value: &str) -> Option<Url> {
    let backslash = Cell::new(false);
    let note = |violation| {
        if violation == SyntaxViolation::Backslash {
            backslash.set(true);
        }
    };
    Url::options()
        .syntax_violation_callback(Some(&note))
        .parse(value)
        .ok()
        .filter(|url| !backslash.get() && matches!(url.scheme(), "http" | "https"))
}

/// Puts what the library read in place of the text of a checked URL setting, so that what was judged is what is used:
/// the library takes spaces, line ends or a single slash that a client does not. A text it does not read stays.
pub(crate) fn as_read(value: &mut Option<String>, form: fn(Url) -> String) {
    if let Some(url) = value.as_deref().and_then(web_url) {
        *value = Some(form(url));
    }
}

pub(crate) fn require(path: String, present: bool, errs: &mut Vec<ConfigError>) {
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
pub(crate) fn credentials(base: &str, cred: &Credentials, errs: &mut Vec<ConfigError>) {
    let kind = cred.kind.unwrap_or(CredentialsKind::Chain);
    let (allowed, required): (&[&str], &[&str]) = match kind {
        CredentialsKind::Chain => (&[], &[]),
        CredentialsKind::Static => (
            &["accessKeyId", "secretAccessKey", "sessionToken"],
            &["accessKeyId", "secretAccessKey"],
        ),
        CredentialsKind::AssumeRole => (
            &["roleArn", "sessionName", "externalId", "stsEndpoint"],
            &["roleArn"],
        ),
        CredentialsKind::WebIdentity => (
            &["roleArn", "tokenFile", "sessionName", "stsEndpoint"],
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
        ("stsEndpoint", cred.sts_endpoint.as_deref()),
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
    http_url(
        &format!("{base}.stsEndpoint"),
        cred.sts_endpoint.as_deref().unwrap_or(""),
        errs,
    );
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

/// `hostport` of the validator library with `nospace` and `excludes=@`: a host or IP, a port from 1 to 65535.
pub(crate) fn address_problem(address: &str) -> Option<&'static str> {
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

pub(crate) fn duplicates<'a>(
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

/// `cloudKeyJSON`: a clean relative key (`storekit.ValidCloudKey`) that ends in `.json`.
pub(crate) fn clean_json_key(key: &str) -> bool {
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
        flag_entry(&format!("{path}[{index}]"), entry, toml, errs);
    }
}

/// One entry of `flags.sources` or `flags.segments` at `base`.
fn flag_entry(base: &str, entry: &FlagEntry, toml: bool, errs: &mut Vec<ConfigError>) {
    let key = entry.key.as_deref().unwrap_or("");
    let prefix = entry.prefix.as_deref().unwrap_or("");
    if key.is_empty() == prefix.is_empty() {
        errs.push(invalid(
            base,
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
                base,
                "invalid value: expected a key without a leading slash and without ..",
            ));
        }
    }
}

fn flag_key_extension(key: &str, toml: bool) -> bool {
    let ext = key
        .rfind('.')
        .and_then(|dot| key.get(dot..))
        .map_or_else(String::new, str::to_ascii_lowercase);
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
pub(crate) fn serve_layout(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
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
    let (Some(&api), Some(&ops)) = (roles.get(&Role::Api), roles.get(&Role::Ops)) else {
        return;
    };
    shared_port(api, ops, errs);
}

/// An api and an ops listener, each with its place in the list and its address, that cannot both bind.
fn shared_port(
    (api, api_address): (usize, &str),
    (ops, ops_address): (usize, &str),
    errs: &mut Vec<ConfigError>,
) {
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

/// `swagger` (`server_settings.go`): the document needs an ops listener, and its public URL needs the document.
fn swagger(boot: &Bootstrap, errs: &mut Vec<ConfigError>) {
    const ENABLED: &str = "server.ops.swagger.enabled";
    const URL: &str = "server.ops.swagger.publicUrl";
    let Some(swagger) = boot
        .server
        .ops
        .as_ref()
        .and_then(|ops| ops.swagger.as_ref())
    else {
        return;
    };
    let ops = boot
        .server
        .listeners
        .iter()
        .any(|listener| listener.role == Some(Role::Ops));
    if swagger.enabled && !ops {
        errs.push(invalid(
            ENABLED,
            "needs a listener with role ops, the API document is never served on the api listener",
        ));
    }
    let Some(url) = swagger.public_url.as_deref().filter(|url| !url.is_empty()) else {
        return;
    };
    if !swagger.enabled {
        errs.push(invalid(URL, "needs server.ops.swagger.enabled: true"));
    }
    if let Err(refused) = web_origin(url) {
        errs.push(invalid(URL, refused.to_string()));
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
        let path = format!("exporters.{}", boot.exporter_name(name));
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
    segment_cache(section, errs);
    let Some(resolver) = &section.resolver else {
        return;
    };
    segment_tuning(resolver, errs);
    let counts = [
        ("maxOverdue", resolver.max_overdue),
        ("maxIdBytes", resolver.max_id_bytes),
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

/// `segments.lru`.
fn segment_cache(section: &Segments, errs: &mut Vec<ConfigError>) {
    let Some(lru) = &section.lru else {
        return;
    };
    for (key, value) in [("maxEntries", lru.max_entries), ("shards", lru.shards)] {
        if value.is_some_and(|v| v < MIN_SEGMENT_COUNT) {
            errs.push(invalid(
                format!("segments.lru.{key}"),
                "invalid value: must be at least 1",
            ));
        }
    }
}

/// `segments.resolver.default`: the removed settings and the bounds of those that are read.
fn segment_tuning(resolver: &SegmentResolver, errs: &mut Vec<ConfigError>) {
    let tuning = resolver.default;
    let removed = [
        (
            "breakerFailures",
            "breaker.failures",
            tuning.is_some_and(|d| d.breaker_failures),
        ),
        (
            "breakerCooldown",
            "breaker.cooldown",
            tuning.is_some_and(|d| d.breaker_cooldown),
        ),
    ];
    for (key, new, written) in removed {
        if written {
            errs.push(invalid(
                format!("segments.resolver.default.{key}"),
                format!("unknown key: \"{key}\" is removed: write segments.resolver.default.{new}"),
            ));
        }
    }
    if let Some(new) = tuning.and_then(|d| d.no_breaker) {
        errs.push(invalid(
            "segments.resolver.default.noBreaker",
            format!("unknown key: \"noBreaker\" is removed: write segments.resolver.default.{new}"),
        ));
    }
    let limit = tuning.and_then(|d| d.concurrency).and_then(|c| c.limit);
    if limit.is_some_and(|v| v < 0) {
        errs.push(invalid(
            "segments.resolver.default.concurrency.limit",
            "invalid value: expected at least 0",
        ));
    }
    // semaphore `BreakerSettings.Problems` words this one unlike its counts
    let failures = tuning.and_then(|d| d.breaker).and_then(|b| b.failures);
    if failures.is_some_and(|v| v < MIN_SEGMENT_COUNT) {
        errs.push(invalid(
            "segments.resolver.default.breaker.failures",
            "invalid value: must be at least 1",
        ));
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

/// An entry of `flagSets.sources`, as the rules of its connection see it.
pub(crate) struct SourceEntry<'a> {
    /// The path of the entry.
    pub(crate) base: &'a str,
    /// The name of the connection.
    pub(crate) connection: Told<'a>,
    /// `key`, when set and not empty.
    pub(crate) key: Option<&'a str>,
    /// `prefix`, when set and not empty.
    pub(crate) prefix: Option<&'a str>,
}

impl SourceEntry<'_> {
    /// A source that reads by prefix takes no `key`.
    pub(crate) fn refuse_key(&self, errs: &mut Vec<ConfigError>) {
        let Self {
            base, connection, ..
        } = *self;
        if self.key.is_some() {
            errs.push(ConfigError::invalid(
                format!("{base}.key"),
                format!(
                    "connection \"{connection}\" is not of type http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb: use prefix"
                ),
            ));
        }
    }
}

impl Bootstrap {
    /// The sections that are checked by value, after the typed read.
    pub(crate) fn validate_sections(&self, errs: &mut Vec<ConfigError>) {
        for (name, connection) in &self.connections {
            connection.check(self.connection_name(name), errs);
        }
        if let Some(flags) = &self.flags {
            default_flag_set(flags, errs);
        }
        listeners(self, errs);
        server_limits(self, errs);
        swagger(self, errs);
        segments(self, errs);
        metrics(self, errs);
        exporters(self, errs);
    }
}

/// What a tolerant reading of a file gives.
#[derive(Debug)]
pub(crate) struct Tolerant<T> {
    /// What decodes, a missing required field written in its place; `None` for a file with no readable mapping.
    pub(crate) value: Option<T>,
    /// Every fault, as the load words one.
    pub(crate) faults: Vec<String>,
    /// The key paths, as the file writes them, of what is not read.
    pub(crate) lost: Vec<String>,
    /// For each list an element was taken out of, the place in the file of each element that is left.
    pub(crate) places: BTreeMap<String, Vec<usize>>,
    /// Some of the file was not read at all: no rule may then say that the file lacks a thing.
    pub(crate) cut: bool,
    /// The names of the connections and exporters in the order the file writes them, repeated ones too.
    pub(crate) written: crate::Names,
}

/// `line` with each place in a list that an element was taken out of written as the file has it.
pub(crate) fn written_places(line: &str, places: &BTreeMap<String, Vec<usize>>) -> String {
    if places.is_empty() {
        return line.to_owned();
    }
    let subject = line.split_once(": ").map_or(line, |(path, _)| path);
    let part_of_path = |c: char| c.is_ascii_alphanumeric() || "_.-[]@".contains(c);
    let mut out = String::with_capacity(line.len());
    let mut own = String::new();
    let mut pieces = line.split('[');
    out.push_str(pieces.next().unwrap_or_default());
    for piece in pieces {
        let list = out.rsplit(|c| !part_of_path(c)).next().unwrap_or_default();
        // `protocols[0]` in the words of a rule is the list beside the one the line is about
        let kept = places.get(list).or_else(|| {
            places
                .iter()
                .find(|(path, _)| {
                    path.rsplit_once('.').is_some_and(|(above, name)| {
                        name == list && (own.starts_with(above) || subject.starts_with(above))
                    })
                })
                .map(|(_, kept)| kept)
        });
        out.push('[');
        let (number, rest) = piece.split_once(']').unwrap_or((piece, ""));
        let written = number
            .parse::<usize>()
            .ok()
            .and_then(|at| kept.and_then(|kept| kept.get(at)));
        match written {
            Some(at) => {
                out.push_str(&at.to_string());
                out.push(']');
                out.push_str(rest);
            }
            None => out.push_str(piece),
        }
        if own.is_empty() {
            out.split_once(": ")
                .map_or(out.as_str(), |(path, _)| path)
                .clone_into(&mut own);
        }
    }
    out
}
