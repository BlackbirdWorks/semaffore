//! The `s3` connection: its settings and every rule of the bootstrap file about them.

use std::collections::BTreeMap;

use serde::Deserialize;
use yaml_serde::Value;

use super::{ClientBlock, ClientKeys, Serves};
use crate::bootstrap::{ChecksumMode, Credentials, Retry, Startup, Timeouts};
use crate::error::ConfigError;
use crate::rules::{
    MAX_ATTEMPTS, MIN_ATTEMPTS, SourceEntry, credentials, http_url, invalid, require,
};

/// The keys semaphore takes in the `client` block of an AWS connection: the fields of `connection.ClientSettings`
/// (`internal/connection/clientsection.go`) in the lowerCamel form of `optyaml`, and its `http` section. Sorted.
pub(super) const CLIENT_SETTINGS: &[&str] = &[
    "disableMultiRegionAccessPoints",
    "disableRequestCompression",
    "http",
    "requestMinCompressSizeBytes",
    "retryMaxAttempts",
    "retryMode",
    "useARNRegion",
    "useAccelerate",
    "useDualStackEndpoint",
    "useFIPSEndpoint",
    "usePathStyle",
];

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
    pub client: ClientBlock,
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

impl S3Connection {
    /// Flag and segments files are read from a bucket.
    pub(super) const SERVES: Serves = Serves { flags: true };

    /// The keys of the `client` block that are applied.
    const APPLIED_CLIENT: &'static [&'static str] = &["retryMode"];

    pub(super) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        let conn = self;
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

    pub(super) fn check_source(&self, entry: &SourceEntry<'_>, errs: &mut Vec<ConfigError>) {
        // independent checks: a missing bucket and a forbidden key are both reported (semaphore `validate_refs.go`)
        if self.bucket.as_deref().is_none_or(str::is_empty) {
            let SourceEntry {
                base, connection, ..
            } = *entry;
            errs.push(ConfigError::invalid(
                format!("{base}.connection"),
                format!("connection {connection:?} sets no bucket"),
            ));
        }
        entry.refuse_key(errs);
    }

    pub(super) fn client_block(&self) -> ClientKeys<'_> {
        ClientKeys {
            written: &self.client,
            applied: Self::APPLIED_CLIENT,
            known: CLIENT_SETTINGS,
        }
    }
}
