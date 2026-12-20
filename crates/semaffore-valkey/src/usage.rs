//! The key layout of the usage counters, equal to semaphore `internal/usagekit/layout` (`layout.go`, version `v1`).
//!
//! For a flag set `tenant` and the default prefix, all in UTC:
//!
//! ```text
//! semaphore:usage:v1:{tenant}:h:2026-12-09T14   hash flag key -> count of that hour
//! semaphore:usage:v1:{tenant}:d:2026-12-09      hash flag key -> count of that day
//! semaphore:usage:v1:{tenant}:last              sorted set flag key -> last use (Unix seconds)
//! semaphore:usage:v1:{tenant}:m:<instance>      delivery marker of one exporter instance
//! semaphore:usage:v1:retention                  JSON note of the retentions (no hash tag)
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::segments::StoreError;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{UsageError, UsageRecord, UsageSink};
use thiserror::Error;

use crate::ValkeyStore;

/// The prefix of every key unless another is set (Go `layout.DefaultPrefix`).
pub const DEFAULT_PREFIX: &str = "semaphore:usage";
const VERSION: &str = "v1";

/// A key prefix that cannot be used.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("usage: key prefix must not hold a brace")]
pub struct InvalidPrefix;

/// The keys of the usage store (Go `layout.Layout`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    prefix: String,
}

impl Layout {
    /// The layout of a prefix; empty takes [`DEFAULT_PREFIX`].
    ///
    /// # Errors
    /// [`InvalidPrefix`] for a prefix with a brace (Go `ErrInvalidKeyPrefix`).
    pub fn new(prefix: &str) -> Result<Self, InvalidPrefix> {
        if prefix.contains(['{', '}']) {
            return Err(InvalidPrefix);
        }
        let prefix = if prefix.is_empty() {
            DEFAULT_PREFIX
        } else {
            prefix
        };
        Ok(Self {
            prefix: prefix.to_owned(),
        })
    }

    fn tag(&self, flag_set: &str) -> String {
        format!("{}:{VERSION}:{{{}}}:", self.prefix, escape(flag_set))
    }

    /// The hourly bucket of the instant (Unix seconds): `...:h:2026-12-09T14`.
    #[must_use]
    pub fn hour_key(&self, flag_set: &str, at: Timestamp) -> String {
        format!("{}h:{}", self.tag(flag_set), at.strftime("%Y-%m-%dT%H"))
    }

    /// The daily bucket of the instant: `...:d:2026-12-09`.
    #[must_use]
    pub fn day_key(&self, flag_set: &str, at: Timestamp) -> String {
        format!("{}d:{}", self.tag(flag_set), at.strftime("%Y-%m-%d"))
    }

    /// The sorted set of last uses.
    #[must_use]
    pub fn last_key(&self, flag_set: &str) -> String {
        format!("{}last", self.tag(flag_set))
    }

    /// The delivery marker key of one exporter instance.
    #[must_use]
    pub fn marker_key(&self, flag_set: &str, instance: &str) -> String {
        format!("{}m:{instance}", self.tag(flag_set))
    }

    /// The retentions note (no hash tag).
    #[must_use]
    pub fn retention_key(&self) -> String {
        format!("{}:{VERSION}:retention", self.prefix)
    }
}

/// `%`, `{` and `}` as `%25`, `%7B`, `%7D`; an empty name as `%` (Go `escape`).
fn escape(name: &str) -> String {
    if name.is_empty() {
        return "%".to_owned();
    }
    name.replace('%', "%25")
        .replace('{', "%7B")
        .replace('}', "%7D")
}

/// What the usage counters keep and for how long (Go `usagefold` defaults: `usage.DefaultHourlyRetention` and
/// siblings). Zero turns a kind of bucket off; a zero last-use retention never prunes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// Hourly buckets (default 168 h).
    pub hourly: Duration,
    /// Daily buckets (default 720 h).
    pub daily: Duration,
    /// The last-use set (default 8760 h).
    pub last_used: Duration,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            hourly: Duration::from_hours(168),
            daily: Duration::from_hours(720),
            last_used: Duration::from_hours(8760),
        }
    }
}

const HOUR: i64 = 3600;
const DAY: i64 = 86_400;
/// Life of a delivery marker (Go `markerTTL`).
const MARKER_TTL_SECONDS: i64 = 7200;

fn secs(duration: Duration) -> i64 {
    i64::try_from(duration.as_secs()).unwrap_or(i64::MAX)
}

const fn floor(at: i64, span: i64) -> i64 {
    at.div_euclid(span).saturating_mul(span)
}

fn cmd(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|p| (*p).to_owned()).collect()
}

/// The usage sink on Valkey, on its own client.
///
/// The client is built from the `connection` of the exporter. One chunk (the flags of one flag set, at most 500) is one
/// `MULTI`/`EXEC`, the commands of Go `kvusage.buildOps` in its order.
pub struct ValkeyUsageSink {
    store: ValkeyStore,
    layout: Layout,
    retention: Retention,
    now: Box<dyn Fn() -> i64 + Send + Sync>,
    instance: String,
    sequence: AtomicU64,
}

impl std::fmt::Debug for ValkeyUsageSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValkeyUsageSink").finish_non_exhaustive()
    }
}

impl ValkeyUsageSink {
    /// A sink on `store` with the key prefix of `layout`; `now` is Unix seconds (UTC), the clock of the expiry and the
    /// pruning. `instance` makes the delivery marker keys of this process unique.
    #[must_use]
    pub fn new(
        store: ValkeyStore,
        layout: Layout,
        retention: Retention,
        now: Box<dyn Fn() -> i64 + Send + Sync>,
        instance: &str,
    ) -> Self {
        Self {
            store,
            layout,
            retention,
            now,
            instance: instance.to_owned(),
            sequence: AtomicU64::new(0),
        }
    }

    /// How many writes the server has refused as read-only.
    #[must_use]
    pub fn read_only_refusals(&self) -> u64 {
        self.store.read_only_refusals()
    }

    /// The commands of one chunk (Go `buildOps`): per bucket key in key order `HINCRBY` of each flag in flag order and
    /// `EXPIREAT`; `ZADD GT` of the last uses; with a last-use retention `ZREMRANGEBYSCORE -inf (cutoff` and `EXPIREAT`,
    /// else `PERSIST`; the marker `SET ... EX`.
    fn commands(&self, flag_set: &str, records: &[UsageRecord], now: i64) -> Vec<Vec<String>> {
        let mut buckets: BTreeMap<String, (i64, BTreeMap<&str, i64>)> = BTreeMap::new();
        let mut last: BTreeMap<&str, i64> = BTreeMap::new();
        for record in records.iter().filter(|r| r.count > 0) {
            let used = record.last_used;
            if !self.retention.hourly.is_zero() {
                let start = floor(used, HOUR);
                let expire = start
                    .saturating_add(HOUR)
                    .saturating_add(secs(self.retention.hourly));
                if let Ok(at) = Timestamp::from_second(start) {
                    let entry = buckets
                        .entry(self.layout.hour_key(flag_set, at))
                        .or_insert((expire, BTreeMap::new()));
                    let total = entry.1.entry(&record.flag).or_insert(0);
                    *total = total.saturating_add(record.count);
                }
            }
            if !self.retention.daily.is_zero() {
                let start = floor(used, DAY);
                let expire = start
                    .saturating_add(DAY)
                    .saturating_add(secs(self.retention.daily));
                if let Ok(at) = Timestamp::from_second(start) {
                    let entry = buckets
                        .entry(self.layout.day_key(flag_set, at))
                        .or_insert((expire, BTreeMap::new()));
                    let total = entry.1.entry(&record.flag).or_insert(0);
                    *total = total.saturating_add(record.count);
                }
            }
            let slot = last.entry(&record.flag).or_insert(used);
            *slot = (*slot).max(used);
        }
        let mut ops = Vec::new();
        for (key, (expire, counts)) in &buckets {
            for (flag, count) in counts {
                ops.push(cmd(&["HINCRBY", key, flag, &count.to_string()]));
            }
            ops.push(cmd(&["EXPIREAT", key, &expire.to_string()]));
        }
        let last_key = self.layout.last_key(flag_set);
        let mut zadd = cmd(&["ZADD", &last_key, "GT"]);
        for (flag, score) in &last {
            zadd.push(score.to_string());
            zadd.push((*flag).to_owned());
        }
        ops.push(zadd);
        if self.retention.last_used.is_zero() {
            ops.push(cmd(&["PERSIST", &last_key]));
        } else {
            let cutoff = now.saturating_sub(secs(self.retention.last_used));
            ops.push(cmd(&[
                "ZREMRANGEBYSCORE",
                &last_key,
                "-inf",
                &format!("({cutoff}"),
            ]));
            let expire = now.saturating_add(secs(self.retention.last_used));
            ops.push(cmd(&["EXPIREAT", &last_key, &expire.to_string()]));
        }
        let seq = self
            .sequence
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let id = format!("{}-{seq}", self.instance);
        ops.push(cmd(&[
            "SET",
            &self.layout.marker_key(flag_set, &self.instance),
            &id,
            "EX",
            &MARKER_TTL_SECONDS.to_string(),
        ]));
        ops
    }
}

impl UsageSink for ValkeyUsageSink {
    fn export<'a>(&'a self, records: &'a [UsageRecord]) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            let Some(first) = records.first() else {
                return Ok(());
            };
            let ops = self.commands(&first.flag_set, records, (self.now)());
            match self.store.transaction(&ops).await {
                Ok(()) => Ok(()),
                Err(StoreError::ReadOnly) => Err(UsageError::ReadOnly),
                Err(StoreError::Unavailable) => Err(UsageError::Unavailable),
                Err(_) => Err(UsageError::Refused),
            }
        })
    }
}
