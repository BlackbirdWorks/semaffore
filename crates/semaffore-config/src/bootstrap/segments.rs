//! The `segments` block and the tuning of a segment definition.

use serde::Deserialize;

use super::written;
use crate::ignored::Unread;
use crate::scalar::Duration;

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
