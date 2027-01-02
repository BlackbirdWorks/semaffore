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

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::{AttemptId, BoxFuture, Settlement, UsageError, UsageRecord, UsageSink};
use thiserror::Error;

use crate::{Owned, ValkeyStore, WriteError};

/// The prefix of every key unless another is set (Go `layout.DefaultPrefix`).
const DEFAULT_PREFIX: &str = "semaphore:usage";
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
    /// The layout of a prefix; empty takes `semaphore:usage`.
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

    /// The keys of a usage exporter, under its `keyPrefix`.
    ///
    /// # Errors
    /// [`InvalidPrefix`] as [`Self::new`].
    ///
    /// ```
    /// # let text = "version: 2\nconnections: {v: {type: valkey, addresses: ['localhost:6379']}, fs: {type: file, path: .}}\n\
    /// #     exporters: {u: {kind: valkey, eventType: usage, connection: v, keyPrefix: mine}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// # let bootstrap = semaffore_config::Bootstrap::from_yaml_with(text, &Default::default())?;
    /// use semaffore_valkey::Layout;
    ///
    /// assert_eq!(Layout::from_exporter(&bootstrap.exporters["u"])?, Layout::new("mine")?);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_exporter(exporter: &semaffore_config::Exporter) -> Result<Self, InvalidPrefix> {
        Self::new(exporter.key_prefix.as_deref().unwrap_or_default())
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

/// Both kinds of bucket turned off.
///
/// ```
/// use semaffore_valkey::NoBuckets;
///
/// assert_eq!(NoBuckets.to_string(), NoBuckets::REASON);
/// ```
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("{}", Self::REASON)]
pub struct NoBuckets;

impl NoBuckets {
    /// What is wrong with the exporter entry.
    pub const REASON: &'static str = "hourlyBuckets and dailyBuckets cannot both be false";
}

/// The retention of a kind of bucket: zero when it is off (Go `retentionOf`).
fn bucket(
    on: Option<bool>,
    set: Option<semaffore_config::Duration>,
    default: Duration,
) -> Duration {
    if on == Some(false) {
        return Duration::ZERO;
    }
    set.map_or(default, semaffore_config::Duration::get)
}

impl Retention {
    /// The buckets of a usage exporter: one of the two kinds at least.
    ///
    /// # Errors
    /// [`NoBuckets`] when both are off.
    ///
    /// ```
    /// use semaffore_valkey::{Layout, Retention};
    ///
    /// let text = "version: 2\nconnections: {v: {type: valkey, addresses: ['localhost:6379']}, fs: {type: file, path: .}}\n\
    ///     exporters: {u: {kind: valkey, eventType: usage, connection: v}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = semaffore_config::Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let exporter = &bootstrap.exporters["u"];
    /// assert_eq!(Retention::from_exporter(exporter)?, Retention::default());
    /// assert_eq!(Layout::from_exporter(exporter)?, Layout::new("")?);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_exporter(exporter: &semaffore_config::Exporter) -> Result<Self, NoBuckets> {
        let defaults = Self::default();
        let retention = Self {
            hourly: bucket(
                exporter.hourly_buckets,
                exporter.hourly_retention,
                defaults.hourly,
            ),
            daily: bucket(
                exporter.daily_buckets,
                exporter.daily_retention,
                defaults.daily,
            ),
            last_used: exporter
                .last_used_retention
                .map_or(defaults.last_used, semaffore_config::DelayOrZero::get),
        };
        if retention.hourly.is_zero() && retention.daily.is_zero() {
            return Err(NoBuckets);
        }
        Ok(retention)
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
    store: Arc<ValkeyStore>,
    layout: Layout,
    retention: Retention,
    now: Box<dyn Fn() -> i64 + Send + Sync>,
    instance: String,
    sequence: AtomicU64,
    attempts: Mutex<HashMap<u64, Attempt>>,
    markers: Mutex<MarkerState>,
    /// True until the retentions note is tried (Go `Engine.announce`).
    announce: AtomicBool,
    /// True after a `MULTI`/`EXEC` probe passed on the connection.
    tx_probed: AtomicBool,
    /// True while a refused `MULTI` warning has been logged and not yet cleared.
    tx_refused_logged: AtomicBool,
    /// The write of the retentions note, beside the flush; ended with the sink.
    note: Owned,
}

/// One transaction whose answer was lost: the key and id of its marker and when it was sent (Go `attempt`).
#[derive(Debug, Clone)]
struct Attempt {
    key: String,
    id: String,
    at: i64,
}

/// The commands of one chunk, and for each `HINCRBY` what it counts (Go `Op` with `Weight`, `Rollup`).
struct Built {
    ops: Vec<Vec<String>>,
    uses: Vec<Option<CountedUse>>,
}

/// What one `HINCRBY` counts: the flag, the uses, the day it belongs to and whether the key is the daily one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CountedUse {
    flag: String,
    weight: i64,
    day: i64,
    daily: bool,
}

/// One bucket key of a chunk.
struct Bucket {
    expire: i64,
    day: i64,
    daily: bool,
    counts: BTreeMap<String, i64>,
}

/// The uses the store refused in an applied transaction, each use once (Go `lostUses`): a use is counted in an hourly and
/// in a daily counter, so when both refused it, or the daily one alone, the daily count is what is lost; when only
/// hourly counters refused, the sum of those is.
fn lost_uses(built: &Built, refused: &[Option<String>]) -> i64 {
    let mut groups: BTreeMap<(i64, &str), (i64, i64)> = BTreeMap::new();
    for (counted, reply) in built.uses.iter().zip(refused) {
        let (Some(counted), Some(_)) = (counted, reply) else {
            continue;
        };
        let held = groups
            .entry((counted.day, counted.flag.as_str()))
            .or_insert((0, 0));
        if counted.daily {
            held.0 = held.0.saturating_add(counted.weight);
        } else {
            held.1 = held.1.saturating_add(counted.weight);
        }
    }
    groups
        .values()
        .map(|(daily, hourly)| (*daily).max(*hourly))
        .fold(0_i64, i64::saturating_add)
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
            store: Arc::new(store),
            layout,
            retention,
            now,
            instance: instance.to_owned(),
            sequence: AtomicU64::new(0),
            attempts: Mutex::new(HashMap::new()),
            markers: Mutex::new(MarkerState::default()),
            announce: AtomicBool::new(true),
            tx_probed: AtomicBool::new(false),
            tx_refused_logged: AtomicBool::new(false),
            note: Owned::default(),
        }
    }

    /// The counts of a chunk by bucket key, and the last use of each flag.
    fn fold<'a>(
        &self,
        flag_set: &str,
        records: &'a [UsageRecord],
    ) -> (BTreeMap<String, Bucket>, BTreeMap<&'a str, i64>) {
        let mut buckets: BTreeMap<String, Bucket> = BTreeMap::new();
        let mut last: BTreeMap<&str, i64> = BTreeMap::new();
        for record in records.iter().filter(|r| r.count > 0) {
            let used = record.last_used;
            let day = floor(used, DAY);
            if !self.retention.hourly.is_zero() {
                let start = floor(used, HOUR);
                let expire = start
                    .saturating_add(HOUR)
                    .saturating_add(secs(self.retention.hourly));
                if let Ok(at) = Timestamp::from_second(start) {
                    let entry = buckets
                        .entry(self.layout.hour_key(flag_set, at))
                        .or_insert_with(|| Bucket {
                            expire,
                            day,
                            daily: false,
                            counts: BTreeMap::new(),
                        });
                    let total = entry.counts.entry(record.flag.clone()).or_insert(0);
                    *total = total.saturating_add(record.count);
                }
            }
            if !self.retention.daily.is_zero() {
                let expire = day
                    .saturating_add(DAY)
                    .saturating_add(secs(self.retention.daily));
                if let Ok(at) = Timestamp::from_second(day) {
                    let entry = buckets
                        .entry(self.layout.day_key(flag_set, at))
                        .or_insert_with(|| Bucket {
                            expire,
                            day,
                            daily: true,
                            counts: BTreeMap::new(),
                        });
                    let total = entry.counts.entry(record.flag.clone()).or_insert(0);
                    *total = total.saturating_add(record.count);
                }
            }
            let slot = last.entry(&record.flag).or_insert(used);
            *slot = (*slot).max(used);
        }
        (buckets, last)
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
    ) -> Built {
        let (buckets, last) = self.fold(flag_set, records);
        let mut ops = Vec::new();
        let mut uses = Vec::new();
        for (key, bucket) in &buckets {
            for (flag, count) in &bucket.counts {
                ops.push(cmd(&["HINCRBY", key, flag, &count.to_string()]));
                uses.push(Some(CountedUse {
                    flag: flag.clone(),
                    weight: *count,
                    day: bucket.day,
                    daily: bucket.daily,
                }));
            }
            ops.push(cmd(&["EXPIREAT", key, &bucket.expire.to_string()]));
            uses.push(None);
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
        uses.resize(ops.len(), None);
        Built { ops, uses }
    }
}

impl ValkeyUsageSink {
    /// Starts the write of the retentions note, so that a reader learns the retentions from the store (Go
    /// `announceOnce`): one `SET` with no expiry, tried once for the connection, a failure told once. No flush waits for
    /// it but the one at shutdown ([`UsageSink::finish`]). It is started only once the store has answered a transaction (Go probes the store first), so an outage does
    /// not spend the one try.
    fn announce(&self, now: i64) {
        if !self.announce.swap(false, Ordering::Relaxed) {
            return;
        }
        let Ok(stamp) = Timestamp::from_second(now) else {
            return;
        };
        let note = format!(
            r#"{{"updatedAt":"{stamp}","hourlySeconds":{},"dailySeconds":{},"lastUsedSeconds":{},"version":1}}"#,
            secs(self.retention.hourly),
            secs(self.retention.daily),
            secs(self.retention.last_used),
        );
        let key = self.layout.retention_key();
        let store = Arc::clone(&self.store);
        self.note.keep(tokio::spawn(async move {
            if store.set(&key, &note).await.is_err() {
                tracing::warn!(
                    "the usage exporter cannot write its retentions note: readers use their own defaults"
                );
            }
        }));
    }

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
        let mut state = self.markers.lock();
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
        let mut state = self.markers.lock();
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
        self.attempts.lock().insert(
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
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn open_attempts(&self) -> usize {
        self.attempts.lock().len()
    }

    /// One chunk as one transaction, sent only after `MULTI` was proved to work: until then a refusal of it leaves the
    /// counts owed. A refusal is read by its reply code (Go `judge`): a read-only store is [`UsageError::ReadOnly`];
    /// `ERR`, `NOPERM` and `WRONGTYPE` are final, every other reply leaves the counts owed. A `NOPERM` that names the
    /// marker command (`SET`) or no command (a key pattern) sends the chunk again without a marker (Go
    /// `resendUnmarked`). A `MULTI` refused in a batch is final too, since its commands may have run, and `MULTI` is
    /// proved again before the next write. Counts refused inside an applied batch are
    /// [`UsageError::PartlyRefused`]. A lost answer is [`UsageError::Lost`] when a marker was written, so that
    /// [`UsageSink::settle`] can tell whether it was applied.
    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(self.write(records, index, None))
    }

    fn export_by<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(self.write(records, index, Some(deadline)))
    }

    fn finish(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.note.finish())
    }

    fn abandon(&self, attempt: AttemptId) {
        self.close(attempt);
    }

    /// Go `resolve`: `GET` of the marker key of the attempt; the id it holds means the transaction was applied.
    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async move {
            let open = self.attempts.lock().get(&attempt.0).cloned();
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
                Err(
                    WriteError::ReadOnly
                    | WriteError::Refused { .. }
                    | WriteError::Owed
                    | WriteError::Lost,
                ) => return Settlement::Unknown,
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
    /// Checks `MULTI`/`EXEC` before sending any counts; returns `Unavailable` if refused (owed under `onExhausted: keep`, dropped once retries exhaust under `onExhausted: drop`).
    async fn ensure_transactions(
        &self,
        flag_set: &str,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), UsageError> {
        if self.tx_probed.load(Ordering::Relaxed) {
            return Ok(());
        }
        let slot = crate::slot_of(&self.layout.last_key(flag_set));
        match self.store.probe_transactions(slot, deadline).await {
            Ok(()) => {
                self.tx_probed.store(true, Ordering::Relaxed);
                if self.tx_refused_logged.swap(false, Ordering::Relaxed) {
                    tracing::info!("the usage exporter can start a transaction again");
                }
                Ok(())
            }
            Err(WriteError::ReadOnly) => Err(UsageError::ReadOnly),
            Err(WriteError::Refused { code, .. }) => {
                if !self.tx_refused_logged.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        code = %code,
                        "the usage exporter cannot start a transaction: nothing is sent"
                    );
                }
                Err(UsageError::Unavailable)
            }
            Err(WriteError::Owed | WriteError::Lost) => Err(UsageError::Unavailable),
        }
    }

    fn note_multi_refused(&self, code: &str) {
        self.tx_probed.store(false, Ordering::Relaxed);
        self.tx_refused_logged.store(true, Ordering::Relaxed);
        tracing::warn!(
            code = %code,
            "the usage store refused MULTI mid-batch: commands may have run outside a transaction; pausing writes until MULTI is allowed again"
        );
    }

    /// Sends one chunk and retries without a marker on marker-only or key-pattern `NOPERM` refusals.
    async fn send_chunk(
        &self,
        records: &[UsageRecord],
        index: usize,
        now: i64,
        deadline: Option<tokio::time::Instant>,
    ) -> (
        Built,
        Option<Marker>,
        Result<Vec<Option<String>>, WriteError>,
    ) {
        let flag_set = records.first().map_or("", |r| r.flag_set.as_str());
        let mut marker = self
            .marker_due(now)
            .then(|| self.new_marker(flag_set, index));
        let mut built = self.commands(flag_set, records, now, marker.as_ref());
        let mut result = self.store.transaction_by(&built.ops, deadline).await;
        if marker.is_some()
            && let Err(WriteError::Refused { code, command }) = &result
            && code == "NOPERM"
            && matches!(command.as_deref(), Some("set") | None)
        {
            let named_set = command.as_deref() == Some("set");
            if named_set {
                self.note_marker(false, true, now);
            }
            marker = None;
            built = self.commands(flag_set, records, now, None);
            result = self.store.transaction_by(&built.ops, deadline).await;
            if !named_set
                && !matches!(&result, Err(WriteError::Refused { code, .. }) if code == "NOPERM")
            {
                self.note_marker(false, true, now);
            }
        }
        (built, marker, result)
    }

    fn finish_committed(
        &self,
        built: &Built,
        marked: bool,
        mut refused: Vec<Option<String>>,
        now: i64,
    ) -> Result<(), UsageError> {
        // a marker refused at run time (Go `markerDenied`): the counts are in, the marker is not
        if marked {
            let denied = refused
                .last()
                .is_some_and(|r| r.as_deref() == Some("NOPERM"));
            self.note_marker(false, denied, now);
            if denied {
                refused.pop();
            }
        }
        let lost = lost_uses(built, &refused);
        if refused.iter().any(Option::is_some) {
            tracing::warn!(
                refused = refused.iter().flatten().count(),
                lost,
                "the usage store applied a transaction but refused some of its commands"
            );
        }
        if lost > 0 {
            Err(UsageError::PartlyRefused(lost))
        } else {
            Ok(())
        }
    }

    /// One chunk as one transaction, waited for no longer than `deadline`.
    async fn write(
        &self,
        records: &[UsageRecord],
        index: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), UsageError> {
        let Some(first) = records.first() else {
            return Ok(());
        };
        self.ensure_transactions(&first.flag_set, deadline).await?;
        let now = (self.now)();
        let (built, marker, result) = self.send_chunk(records, index, now, deadline).await;
        if !matches!(result, Err(WriteError::Owed | WriteError::Lost)) {
            self.announce(now);
        }
        match result {
            Ok(replies) => self.finish_committed(&built, marker.is_some(), replies, now),
            Err(WriteError::ReadOnly) => Err(UsageError::ReadOnly),
            Err(WriteError::Refused { code, command }) if command.as_deref() == Some("multi") => {
                // Commands ran outside a transaction, so marker presence or absence cannot prove what landed:
                // report unconfirmed without resending and pause further writes until the probe passes again.
                self.note_multi_refused(&code);
                Err(UsageError::Refused)
            }
            Err(WriteError::Refused { .. }) => Err(UsageError::Refused),
            Err(WriteError::Owed) => Err(UsageError::Unavailable),
            Err(WriteError::Lost) => Err(marker.map_or(UsageError::Unavailable, |marker| {
                UsageError::Lost(self.open_attempt(marker, now))
            })),
        }
    }

    fn close(&self, attempt: AttemptId) {
        self.attempts.lock().remove(&attempt.0);
    }
}
