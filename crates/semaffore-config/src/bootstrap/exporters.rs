//! The `exporters` block.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::AnyKeys;
use crate::ignored::IgnoredKey;
use crate::scalar::{ByteSize, DelayOrZero, Duration};
use crate::valid_name;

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
    /// route, so the key is ignored with a warning).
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

/// Exporters of a kind with no adapter are left out whole: their keys are not modelled here.
pub(super) fn served_exporters<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Exporter>, D::Error> {
    Option::<BTreeMap<String, AnyKeys>>::deserialize(deserializer)?
        .unwrap_or_default()
        .into_iter()
        .map(|(name, AnyKeys(entry))| (name, entry))
        .filter(|(_, entry)| !IgnoredKey::unserved_exporter(entry))
        .map(|(name, entry)| match Exporter::deserialize(entry) {
            Ok(exporter) => Ok((name, exporter)),
            // a name that is not one is told by its line, which the reader adds to the refusal
            Err(error) => Err(serde::de::Error::custom(if valid_name(&name) {
                format!("exporters.{name}: {error}")
            } else {
                error.to_string()
            })),
        })
        .collect()
}
