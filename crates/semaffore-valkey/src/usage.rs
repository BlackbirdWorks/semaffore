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
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{AttemptId, Settlement, UsageError, UsageRecord, UsageSink};
use thiserror::Error;

use crate::{ValkeyStore, WriteError};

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
/// The age past which an absent marker proves nothing: `markerTTL` less ten minutes (Go `markerSafeAge`).
const MARKER_SAFE_AGE_SECONDS: i64 = MARKER_TTL_SECONDS - 600;
/// How long the exporter writes no marker after the store refused one (Go `markerRetryAfter`).
const MARKER_RETRY_SECONDS: i64 = 600;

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
    attempts: Mutex<HashMap<u64, Attempt>>,
    markers: Mutex<MarkerState>,
}

/// One transaction whose answer was lost: the key and id of its marker and when it was sent (Go `attempt`).
#[derive(Debug, Clone)]
struct Attempt {
    key: String,
    id: String,
    at: i64,
}

/// A delivery marker of one transaction.
struct Marker {
    key: String,
    id: String,
}

/// Whether the store lets the exporter write and read its markers (Go `setRefused`, `getRefused`, `markerRetryAt`).
#[derive(Debug, Default)]
struct MarkerState {
    set_refused: bool,
    get_refused: bool,
    retry_at: i64,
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
            attempts: Mutex::new(HashMap::new()),
            markers: Mutex::new(MarkerState::default()),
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
    fn commands(
        &self,
        flag_set: &str,
        records: &[UsageRecord],
        now: i64,
        marker: Option<&Marker>,
    ) -> Vec<Vec<String>> {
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
        if let Some(marker) = marker {
            ops.push(cmd(&[
                "SET",
                &marker.key,
                &marker.id,
                "EX",
                &MARKER_TTL_SECONDS.to_string(),
            ]));
        }
        ops
    }
}

impl ValkeyUsageSink {
    /// A marker for chunk `index` of `flag_set`: a unique id on a key of its own; chunk 0 keeps the key of an unchunked
    /// set, the others add `-<index>` (Go `newMarker`).
    fn new_marker(&self, flag_set: &str, index: usize) -> Marker {
        let seq = self
            .sequence
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let instance = if index > 0 {
            format!("{}-{index}", self.instance)
        } else {
            self.instance.clone()
        };
        Marker {
            key: self.layout.marker_key(flag_set, &instance),
            id: format!("{}-{seq}", self.instance),
        }
    }

    /// Go `markerDue`: markers are written unless the store refused one; then once in ten minutes to see if it still does.
    fn marker_due(&self, now: i64) -> bool {
        let mut state = self.markers.lock().unwrap_or_else(PoisonError::into_inner);
        if !(state.set_refused || state.get_refused) {
            return true;
        }
        if now < state.retry_at {
            return false;
        }
        state.retry_at = now.saturating_add(MARKER_RETRY_SECONDS);
        true
    }

    /// Go `noteMarker`: the state of the marker commands; told once when it changes.
    fn note_marker(&self, get: bool, refused: bool, now: i64) {
        let mut state = self.markers.lock().unwrap_or_else(PoisonError::into_inner);
        let was = state.set_refused || state.get_refused;
        if !refused && !was {
            return;
        }
        let flag = if get {
            &mut state.get_refused
        } else {
            &mut state.set_refused
        };
        if *flag == refused {
            return;
        }
        *flag = refused;
        let now_refused = state.set_refused || state.get_refused;
        if refused {
            state.retry_at = now.saturating_add(MARKER_RETRY_SECONDS);
        }
        drop(state);
        if now_refused == was {
            return;
        }
        if now_refused {
            tracing::warn!(
                "the usage exporter runs without delivery markers: the user needs SET and GET on the key prefix; until then a count can be counted twice after a lost answer"
            );
        } else {
            tracing::info!("the usage exporter writes its delivery markers again");
        }
    }

    fn open_attempt(&self, marker: Marker, now: i64) -> AttemptId {
        let seq = self
            .sequence
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                seq,
                Attempt {
                    key: marker.key,
                    id: marker.id,
                    at: now,
                },
            );
        AttemptId(seq)
    }
}

impl UsageSink for ValkeyUsageSink {
    /// One chunk as one transaction. A refusal is read by its reply code (Go `judge`): `ERR`, `NOPERM` and `WRONGTYPE`
    /// are final, every other reply leaves the counts owed. A `NOPERM` that names the marker command (`SET`) sends the
    /// chunk again without a marker (Go `resendUnmarked`). A lost answer is [`UsageError::Lost`] when a marker was
    /// written, so that [`UsageSink::settle`] can tell whether it was applied.
    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            let Some(first) = records.first() else {
                return Ok(());
            };
            let now = (self.now)();
            let mut marker = self
                .marker_due(now)
                .then(|| self.new_marker(&first.flag_set, index));
            let ops = self.commands(&first.flag_set, records, now, marker.as_ref());
            let mut result = self.store.transaction(&ops).await;
            if marker.is_some()
                && matches!(&result, Err(WriteError::Refused { code, command })
                    if code == "NOPERM" && command.as_deref() == Some("set"))
            {
                self.note_marker(false, true, now);
                marker = None;
                let plain = self.commands(&first.flag_set, records, now, None);
                result = self.store.transaction(&plain).await;
            } else if marker.is_some() && result.is_ok() {
                self.note_marker(false, false, now);
            }
            match result {
                Ok(()) => Ok(()),
                Err(WriteError::ReadOnly) => Err(UsageError::ReadOnly),
                Err(WriteError::Refused { .. }) => Err(UsageError::Refused),
                Err(WriteError::Owed) => Err(UsageError::Unavailable),
                Err(WriteError::Lost) => Err(marker.map_or(UsageError::Unavailable, |marker| {
                    UsageError::Lost(self.open_attempt(marker, now))
                })),
            }
        })
    }

    /// Go `resolve`: `GET` of the marker key of the attempt; the id it holds means the transaction was applied.
    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async move {
            let open = self
                .attempts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&attempt.0)
                .cloned();
            let Some(open) = open else {
                return Settlement::NotApplied;
            };
            let now = (self.now)();
            let held = match self.store.get(&open.key).await {
                Ok(held) => held,
                Err(WriteError::Refused { code, .. }) if code == "NOPERM" => {
                    self.note_marker(true, true, now);
                    self.close(attempt);
                    return Settlement::NotApplied;
                }
                Err(_) => return Settlement::Unknown,
            };
            self.note_marker(true, false, now);
            self.close(attempt);
            if held.as_deref() == Some(open.id.as_str()) {
                Settlement::Applied
            } else if now.saturating_sub(open.at) > MARKER_SAFE_AGE_SECONDS {
                Settlement::Expired
            } else {
                Settlement::NotApplied
            }
        })
    }
}

impl ValkeyUsageSink {
    fn close(&self, attempt: AttemptId) {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&attempt.0);
    }
}
