//! What `connections` and `auth` share: secret references, admin keys and the settings of a store connection.

use serde::Deserialize;

use crate::apikey::ApiKey;
use crate::error::ConfigError;
use crate::scalar::Duration;
use crate::shown_name;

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

impl Secret {
    pub(super) fn is_set(&self) -> bool {
        [&self.from_env, &self.from_env_b64, &self.from_file]
            .iter()
            .any(|v| v.is_some())
    }
}
