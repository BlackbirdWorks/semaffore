//! The usage flusher: on every tick it folds the ledger into the counts it owes, cuts them into chunks of
//! [`FLAGS_PER_CHUNK`] flags of one flag set and hands each chunk to the [`UsageSink`].
//!
//! Mirrors semaphore `exporter/kvusage`: `FlagsPerTransaction` (the cut), `judge.go` `readOnlyVerdict` and
//! `engine.go` `noteReadOnly` (a refusal with `READONLY` stops the flush, is told once, and the counts stay owed: they
//! wait until the endpoint accepts writes), the retry settings of the exporter entry (`retry`, `onExhausted`: keep or
//! drop) and the drain at shutdown (one last flush inside `drainTimeout`).

mod drive;

use parking_lot::Mutex;
use semaffore_core::SharedTracer;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_eval::Clock;
use tokio::{sync::Notify, time::Instant};

use crate::ledger::UsageLedger;
use semaffore_core::{
    AttemptId, ExporterCounts, ExporterState, ExporterStatus, Settlement, UsageError, UsageRecord,
    UsageSink, Waiter,
};

/// Most flags of one flag set in one chunk, one `MULTI`/`EXEC` (Go `kvusage.FlagsPerTransaction`).
pub const FLAGS_PER_CHUNK: usize = 500;

/// Go `exporter.DefaultQueuedEventsFactor` and `DefaultMinQueuedEvents`.
const QUEUED_FACTOR: usize = 4;
const MIN_QUEUED: usize = 50_000;

/// Go `cloudtimeout.Default`: the bound of one whole flush.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
/// How long after the deadline of the flush a write that did not keep to it is given up. A sink that keeps to it
/// ([`UsageSink::export_by`]) has answered by then.
const OVERRUN: Duration = Duration::from_secs(1);
/// The pause of the early flush after one that failed, doubled with each failure in a row up to the `maxBackoff` of the
/// retry (Go `flushRetryBackoff`).
const EARLY_PAUSE: Duration = Duration::from_secs(1);

/// What to do with the counts of a chunk when its retries are over (Go `onExhausted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnExhausted {
    /// Keep them owed for the next flush (default).
    #[default]
    Keep,
    /// Drop them.
    Drop,
}

/// The retry of one chunk (Go `bootstrap.ExporterRetry`, defaults of `bootstrap/defaults.go`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetrySettings {
    /// Attempts, the first included.
    pub max_attempts: u32,
    /// Wait before the first retry.
    pub initial_backoff: Duration,
    /// Longest wait between two attempts.
    pub max_backoff: Duration,
    /// Longest time of one flush after which no retry starts, the attempts and the waits between them counted.
    pub max_elapsed: Duration,
    /// What to do when the attempts are used up.
    pub on_exhausted: OnExhausted,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
            max_elapsed: Duration::from_secs(30),
            on_exhausted: OnExhausted::Keep,
        }
    }
}

/// The settings of a flusher (Go exporter entry: `flushInterval`, `maxEventInMemory`, `retry`, `drainTimeout`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushSettings {
    /// Time between two flushes.
    pub interval: Duration,
    /// Go `maxEventInMemory`. When the drain of another exporter of the same ledger leaves this many records waiting,
    /// [`Flusher::run`] sends them at once. It bounds the records kept owed through [`Self::max_queued`].
    pub max_in_memory: usize,
    /// Most records kept owed, one for each flag and each hour it was used in; the
    /// oldest over it are dropped and counted. None: the larger of four times [`Self::max_in_memory`] and 50,000 (Go
    /// `exporter.Config.MaxQueuedEvents`).
    pub max_queued: Option<usize>,
    /// Retry of a chunk.
    pub retry: RetrySettings,
    /// Bound of the last flush at shutdown.
    pub drain_timeout: Duration,
    /// Bound of one whole flush, all flag sets together (Go `kvusage.flushTimeout`).
    pub timeout: Duration,
}

impl Default for FlushSettings {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
            max_in_memory: 100_000,
            max_queued: None,
            retry: RetrySettings::default(),
            drain_timeout: Duration::from_secs(10),
            timeout: FLUSH_TIMEOUT,
        }
    }
}

/// A number of an exporter entry that the flusher cannot hold.
///
/// ```
/// use semaffore_usage::ExporterSettingError;
///
/// let error = ExporterSettingError::MaxAttempts;
/// assert_eq!(error.to_string(), error.reason());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ExporterSettingError {
    /// `maxEventInMemory`.
    #[error("{}", Self::MaxInMemory.reason())]
    MaxInMemory,
    /// `retry.maxAttempts`.
    #[error("{}", Self::MaxAttempts.reason())]
    MaxAttempts,
}

impl ExporterSettingError {
    /// What is wrong, naming the key and never its value.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::MaxInMemory => "maxEventInMemory is out of range",
            Self::MaxAttempts => "retry.maxAttempts is out of range",
        }
    }
}

impl FlushSettings {
    /// The flush settings of an exporter entry, defaults of semaphore `bootstrap/defaults.go` for what it leaves out.
    ///
    /// # Errors
    /// [`ExporterSettingError`] for a number out of range.
    ///
    /// ```
    /// use semaffore_usage::FlushSettings;
    ///
    /// let text = "version: 2\nconnections: {v: {type: valkey, addresses: ['localhost:6379']}, fs: {type: file, path: .}}\n\
    ///     exporters: {u: {kind: valkey, eventType: usage, connection: v}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = semaffore_config::Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let settings = FlushSettings::from_exporter(&bootstrap.exporters["u"])?;
    /// assert_eq!(settings, FlushSettings::default());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_exporter(
        exporter: &semaffore_config::Exporter,
    ) -> Result<Self, ExporterSettingError> {
        let mut settings = Self::default();
        if let Some(interval) = exporter.flush_interval {
            settings.interval = interval.get();
        }
        if let Some(max) = exporter.max_event_in_memory {
            settings.max_in_memory =
                usize::try_from(max).map_err(|_| ExporterSettingError::MaxInMemory)?;
        }
        if let Some(drain) = exporter.drain_timeout {
            settings.drain_timeout = drain.get();
        }
        if let Some(retry) = exporter.retry {
            let base = RetrySettings::default();
            settings.retry = RetrySettings {
                max_attempts: retry.max_attempts.map_or(Ok(base.max_attempts), |n| {
                    u32::try_from(n).map_err(|_| ExporterSettingError::MaxAttempts)
                })?,
                initial_backoff: retry
                    .initial_backoff
                    .map_or(base.initial_backoff, semaffore_config::Duration::get),
                max_backoff: retry
                    .max_backoff
                    .map_or(base.max_backoff, semaffore_config::Duration::get),
                max_elapsed: retry
                    .max_elapsed
                    .map_or(base.max_elapsed, semaffore_config::Duration::get),
                on_exhausted: match retry.on_exhausted {
                    Some(semaffore_config::OnExhausted::Drop) => OnExhausted::Drop,
                    Some(semaffore_config::OnExhausted::Keep) | None => OnExhausted::Keep,
                },
            };
        }
        settings.timeout = FLUSH_TIMEOUT.max(settings.retry.max_elapsed);
        Ok(settings)
    }
}

/// Counters of a flusher, for tests and the operator.
#[derive(Debug, Default)]
pub struct FlushStats {
    flushes: AtomicU64,
    chunks: AtomicU64,
    written: AtomicI64,
    dropped: AtomicI64,
    read_only: AtomicU64,
    lost: AtomicI64,
    failed: AtomicU64,
}

impl FlushStats {
    /// Flushes made.
    #[must_use]
    pub fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Relaxed)
    }

    /// Chunks the sink took.
    #[must_use]
    pub fn chunks(&self) -> u64 {
        self.chunks.load(Ordering::Relaxed)
    }

    /// Uses the sink took.
    #[must_use]
    pub fn written(&self) -> i64 {
        self.written.load(Ordering::Relaxed)
    }

    /// Flushes that failed (Go `FlushFailures`).
    #[must_use]
    pub fn failed_flushes(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    /// Flushes the endpoint refused as read-only.
    #[must_use]
    pub fn read_only(&self) -> u64 {
        self.read_only.load(Ordering::Relaxed)
    }
}

/// The counts owed, one record for each flag of a flag set and each hour of its latest use: the sink adds the counts up
/// by the hour, so an outage of hours is written to the hours it happened in, and what a queue holds does not grow with
/// the number of drains (Go queues one event for each drain; both flush early at `maxEventInMemory`).
///
/// Only counts that are in no write are here: a chunk that is sent, or parked for the answer of the store, is taken out
/// first and comes back only when it was not applied, so nothing is added to a write that may already have happened.
#[derive(Default)]
struct Owed(BTreeMap<OwedKey, (i64, i64)>);

/// Flag set, flag and hour (Unix time) of the latest use; the value is the count and the latest use.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct OwedKey {
    flag_set: String,
    flag: String,
    hour: i64,
}

impl Owed {
    fn add(&mut self, record: UsageRecord) {
        let key = OwedKey {
            flag_set: record.flag_set,
            flag: record.flag,
            hour: record.last_used.div_euclid(3600),
        };
        let (count, last_used) = self.0.entry(key).or_insert((0, record.last_used));
        *count = count.saturating_add(record.count);
        *last_used = (*last_used).max(record.last_used);
    }

    fn extend(&mut self, records: impl IntoIterator<Item = UsageRecord>) {
        for record in records {
            self.add(record);
        }
    }

    const fn len(&self) -> usize {
        self.0.len()
    }

    fn total(&self) -> i64 {
        self.0
            .values()
            .map(|(count, _)| *count)
            .fold(0, i64::saturating_add)
    }

    /// Remove the `excess` records used longest ago; the uses they held.
    fn drop_oldest(&mut self, excess: usize) -> i64 {
        let mut used: Vec<i64> = self.0.values().map(|(_, last_used)| *last_used).collect();
        used.sort_unstable();
        let Some(&newest) = excess.checked_sub(1).and_then(|at| used.get(at)) else {
            return 0;
        };
        // those older than the newest one that goes, and as many of its age as make up the number
        let mut of_that_age = excess.saturating_sub(used.partition_point(|at| *at < newest));
        let mut dropped = 0_i64;
        self.0.retain(|_, (count, last_used)| {
            let goes = *last_used < newest || (*last_used == newest && of_that_age > 0);
            if goes {
                if *last_used == newest {
                    of_that_age = of_that_age.saturating_sub(1);
                }
                dropped = dropped.saturating_add(*count);
            }
            !goes
        });
        dropped
    }

    fn take(&mut self) -> Vec<UsageRecord> {
        std::mem::take(&mut self.0)
            .into_iter()
            .map(|(key, (count, last_used))| UsageRecord {
                flag_set: key.flag_set,
                flag: key.flag,
                count,
                last_used,
            })
            .collect()
    }
}

/// The records one exporter owes, bounded: what the flushers of one ledger share with each other.
struct Queue {
    name: String,
    bound: usize,
    /// The records that start an early flush (Go `flushThreshold`: `maxEventInMemory`, at most the bound).
    early_at: usize,
    /// Told by a drain of another exporter that leaves `early_at` records waiting.
    early: Notify,
    owed: Mutex<Owed>,
    stats: Arc<FlushStats>,
    /// True while more records are owed than are kept: the warning is told once for each such episode.
    over_bound: AtomicBool,
}

impl Queue {
    fn new(name: &str, settings: &FlushSettings) -> Arc<Self> {
        let default = settings.max_in_memory.saturating_mul(QUEUED_FACTOR);
        let bound = settings
            .max_queued
            .unwrap_or_else(|| default.max(MIN_QUEUED));
        Arc::new(Self {
            name: name.to_owned(),
            bound,
            early_at: settings.max_in_memory.min(bound).max(1),
            early: Notify::new(),
            owed: Mutex::default(),
            stats: Arc::new(FlushStats::default()),
            over_bound: AtomicBool::new(false),
        })
    }

    /// Drop the oldest of `owed` over the bound and count them (Go drops the oldest events of the queue). Every path
    /// into `owed` ends here: a flush that panics every time never reaches the next [`Flusher::take_owed`].
    fn trim(&self, owed: &mut Owed) {
        let bound = self.bound;
        if owed.len() <= bound {
            return;
        }
        let dropped = owed.drop_oldest(owed.len().saturating_sub(bound));
        self.stats.dropped.fetch_add(dropped, Ordering::Relaxed);
        if !self.over_bound.swap(true, Ordering::Relaxed) {
            tracing::warn!(exporter = %self.name, bound, "usage counts dropped: more records are owed than the queue holds; the oldest go first");
        }
    }

    /// Add the records of a drain; true when so many wait now that they are to be sent early.
    fn push(&self, records: Vec<UsageRecord>) -> bool {
        let mut owed = self.owed.lock();
        owed.extend(records);
        self.trim(&mut owed);
        owed.len() >= self.early_at
    }
}

/// The ledger and the queues of its exporters. The request path never comes here.
struct Fanout {
    ledger: Arc<UsageLedger>,
    queues: Mutex<Vec<Arc<Queue>>>,
}

impl Fanout {
    fn add(&self, queue: Arc<Queue>) {
        self.queues.lock().push(queue);
    }

    fn remove(&self, queue: &Arc<Queue>) {
        self.queues
            .lock()
            .retain(|other| !Arc::ptr_eq(other, queue));
    }

    /// Drain the ledger into every queue. The lock is held over both, so a flusher that drains after another one
    /// finds the records of that drain in its queue. It only guards memory: no store is waited for under it.
    ///
    /// A queue other than the one of the flusher that drains (`own`, which takes its records right after) is told when
    /// it has enough to flush early.
    fn deliver(&self, own: &Arc<Queue>, clock: Option<&(dyn Clock + Send + Sync)>) {
        let queues = self.queues.lock();
        // read under the lock, so that the times of the drains are in their order
        let now = clock.map_or(i64::MAX, |clock| clock.now().as_second());
        let records = self.ledger.drain_at(now);
        let push = |queue: &Arc<Queue>, records: Vec<UsageRecord>| {
            if queue.push(records) && !Arc::ptr_eq(queue, own) {
                queue.early.notify_one();
            }
        };
        if let Some((last, others)) = queues.split_last() {
            for queue in others {
                push(queue, records.clone());
            }
            push(last, records);
        }
    }
}

/// The records of one chunk and its number in its flag set.
struct Chunk {
    index: usize,
    records: Vec<UsageRecord>,
}

/// Cut the records into chunks of [`FLAGS_PER_CHUNK`] flags of one flag set, by the position of the flag in the sorted
/// flags of the set (Go `chunksOf`), so the same flags always make the same chunk.
fn cut(records: Vec<UsageRecord>) -> Vec<Chunk> {
    let mut sets: BTreeMap<String, Vec<UsageRecord>> = BTreeMap::new();
    for record in records {
        sets.entry(record.flag_set.clone())
            .or_default()
            .push(record);
    }
    let mut chunks = Vec::new();
    for (_, set) in sets {
        let flags: BTreeSet<&str> = set.iter().map(|r| r.flag.as_str()).collect();
        let position: HashMap<String, usize> = flags
            .into_iter()
            .enumerate()
            .map(|(at, flag)| (flag.to_owned(), at))
            .collect();
        let mut groups: BTreeMap<usize, Vec<UsageRecord>> = BTreeMap::new();
        for record in set {
            let at = position.get(&record.flag).copied().unwrap_or(0);
            groups
                .entry(at.checked_div(FLAGS_PER_CHUNK).unwrap_or(0))
                .or_default()
                .push(record);
        }
        chunks.extend(
            groups
                .into_iter()
                .map(|(index, records)| Chunk { index, records }),
        );
    }
    chunks
}

/// What a send of one chunk asks of the flush.
enum Sent {
    /// The chunk is settled (written, dropped or counted); the flush goes on.
    Done,
    /// The answer was lost and the chunk is parked: its flag set waits, the others go on.
    Parked,
    /// The chunk could not be written now and stayed owed: its flag set waits, the others go on.
    Skipped,
    /// The store cannot take more now: the flush stops.
    Stop,
    /// The retries are over and the counts were dropped (`onExhausted: drop`); the flush goes on.
    GivenUp,
}

/// Why a chunk stopped retrying in this flush.
#[derive(Clone, Copy)]
enum Exhausted {
    /// The retries ran out before the flush deadline.
    Retries,
    /// The retries ran out at or after the flush deadline.
    RetriesAtDeadline,
    /// The flush deadline (or shutdown) stopped the retries before they ran out.
    Deadline,
}

impl Exhausted {
    const fn of(spent: bool, pass_over: bool) -> Self {
        match (spent, pass_over) {
            (true, false) => Self::Retries,
            (true, true) => Self::RetriesAtDeadline,
            (false, _) => Self::Deadline,
        }
    }
}

/// The time one flush has: all its chunks share it.
struct Pass {
    started: Instant,
    deadline: Instant,
    /// The waits between attempts so far.
    slept: Duration,
    /// A question about a lost answer used up its share of the time.
    cut_short: bool,
    /// The store refused a write of this flush as read-only.
    read_only: bool,
    /// Cancelled at shutdown so retry waits in a periodic flush end promptly.
    stop: Option<tokio_util::sync::CancellationToken>,
    /// The stop ended a retry wait or left a chunk unsent, with time of the flush still left.
    cut: bool,
    /// A flush with a failure of its own is told, cut or not.
    failure: Failure,
}

/// Did something of a flush fail that the stop did not cause?
#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    None,
    Own,
}

impl Pass {
    const fn fail_if(&mut self, own: bool) {
        if own {
            self.failure = Failure::Own;
        }
    }

    fn stopped(&self) -> bool {
        self.stop
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
    }

    fn timed_out(&self) -> bool {
        Instant::now() >= self.deadline
    }

    fn over(&self) -> bool {
        self.timed_out() || self.stopped()
    }

    fn failed_over(&self) -> bool {
        !self.stopped() || self.timed_out()
    }

    /// Waits for `delay` unless shutdown cancels this flush first. Returns `true` when the wait finished normally.
    async fn wait(&self, waiter: &dyn Waiter, delay: Duration) -> bool {
        let Some(stop) = &self.stop else {
            waiter.wait(delay).await;
            return true;
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => false,
            () = waiter.wait(delay) => true,
        }
    }

    /// Half of the time that is left: the most that the questions about lost answers may take, so that one that gets no
    /// answer leaves the other flag sets the rest.
    fn half(&self) -> Instant {
        share(self.deadline, 2)
    }
}

/// The end of the first of `parts` equal parts of the time from now to `until`.
fn share(until: Instant, parts: usize) -> Instant {
    let now = Instant::now();
    let parts = u32::try_from(parts).unwrap_or(u32::MAX);
    let part = until
        .saturating_duration_since(now)
        .checked_div(parts)
        .unwrap_or_default();
    now.checked_add(part).unwrap_or(until)
}

fn flag_set_of(chunk: &Chunk) -> Option<&str> {
    chunk.records.first().map(|r| r.flag_set.as_str())
}

/// The flag set the next flush starts with, when this one ends at chunk `at`: the set of that chunk, or, when it
/// `had_its_turn`, the set that follows it, so that no flag set keeps the others out.
fn go_first(chunks: &[Chunk], at: usize, had_its_turn: bool) -> Option<String> {
    let set = chunks.get(at).and_then(flag_set_of)?;
    let next = if had_its_turn {
        chunks
            .iter()
            .skip(at)
            .chain(chunks.iter().take(at))
            .filter_map(flag_set_of)
            .find(|other| *other != set)
    } else {
        Some(set)
    };
    next.map(str::to_owned)
}

/// Where the next flush starts, after one that did not send everything (Go `sendOrder`).
#[derive(Debug, Default)]
struct Resume {
    /// The flag set that goes first.
    set: Option<String>,
    /// For a flag set that was cut, the number of the chunk it starts with.
    chunk: BTreeMap<String, usize>,
}

impl Resume {
    /// The flush ended at `chunk`: its flag set starts there, and the first such end of a flush names the set that
    /// goes first.
    fn cut_at(&mut self, chunk: &Chunk, go_first: Option<String>) {
        if let Some(set) = flag_set_of(chunk) {
            self.chunk.insert(set.to_owned(), chunk.index);
        }
        self.set = self.set.take().or(go_first);
    }
}

/// The failure that goes on: since the last flush that worked.
#[derive(Debug)]
struct Outage {
    since: Instant,
    flushes: u64,
    /// The warning was told.
    told: bool,
}

/// When [`Flusher::run`] ends, also by an abort at shutdown: what the ledger still holds becomes owed, so the total the
/// shutdown reports counts it.
struct KeepLedger<'a>(&'a Flusher);

impl Drop for KeepLedger<'_> {
    fn drop(&mut self) {
        self.0
            .fanout
            .deliver(&self.0.queue, self.0.clock.as_deref());
    }
}

/// Hands the counts of the ledger to a sink.
///
/// The flushers of one ledger (see [`Flusher::another`]) each have a bounded queue of their own: whichever drains the
/// ledger hands the records to all of them, so a sink that hangs or fails holds back its own queue only.
pub struct Flusher {
    name: String,
    fanout: Arc<Fanout>,
    queue: Arc<Queue>,
    sink: Arc<dyn UsageSink>,
    settings: FlushSettings,
    /// Chunks whose answer was lost and could not be settled yet; settled at the start of the next flush. While one is
    /// open its flag set sends nothing (Go `settleEarlier` blocks that flag set only).
    parked: Mutex<Vec<Parked>>,
    stats: Arc<FlushStats>,
    /// The dropped count that the flushes so far have accounted for: a rise over it, also one from the drain of another
    /// exporter between two flushes, fails the flush that sees it.
    seen_dropped: AtomicI64,
    read_only: AtomicBool,
    /// A batch has been written, and the log said so.
    delivered: AtomicBool,
    // the flag sets whose write ran out a flush
    slow: Mutex<BTreeSet<String>>,
    /// Uses taken from the ledger by the flush that runs and not yet settled, kept, parked or dropped. A flush cut off
    /// by the drain window leaves here what it had not finished, so [`Flusher::owed_count`] still tells of it.
    in_flight: AtomicI64,
    /// The records of the flush that runs that are neither settled nor kept yet, for `/info`.
    in_flight_records: AtomicU64,
    last_failed: AtomicBool,
    timed_out: AtomicBool,
    last_error_at: Mutex<Option<Timestamp>>,
    /// Bounds the dates of a drain, and dates what `/info` says of a failure.
    clock: Option<Arc<dyn Clock + Send + Sync>>,
    outage: Mutex<Option<Outage>>,
    /// The early flushes that failed in a row, and until when none starts.
    early_pause: Mutex<(u32, Option<Instant>)>,
    resume: Mutex<Resume>,
    /// The last flush that had something to send was refused as read-only.
    refused_read_only: AtomicBool,
    panicked: AtomicBool,
    stopped: AtomicBool,
    tracer: OnceLock<SharedTracer>,
}

/// A chunk of one flag set whose answer was lost.
struct Parked {
    attempt: AttemptId,
    flag_set: String,
    records: Vec<UsageRecord>,
}

/// A flusher that is gone takes its queue with it: no later drain fills it.
impl Drop for Flusher {
    fn drop(&mut self) {
        self.fanout.remove(&self.queue);
    }
}

impl std::fmt::Debug for Flusher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flusher")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Flusher {
    /// A flusher of the exporter `name` (used in log lines only).
    #[must_use]
    pub fn new(
        name: &str,
        ledger: Arc<UsageLedger>,
        sink: Arc<dyn UsageSink>,
        settings: FlushSettings,
    ) -> Self {
        let fanout = Arc::new(Fanout {
            ledger,
            queues: Mutex::default(),
        });
        Self::joined(name, fanout, sink, settings)
    }

    /// Keep where the next flush starts.
    fn keep_resume(&self, mut resume: Resume, cut: bool) {
        // nothing was cut: no flag set has a place to come back to
        if !cut {
            resume.chunk.clear();
        }
        *self.resume.lock() = resume;
    }

    /// Put the flag set the last flush did not get to first, and each flag set that was cut at the chunk it was cut
    /// at, so that a store too slow for all of them in one flush does not leave the same ones out every time.
    fn start_where_cut(&self, chunks: &mut [Chunk]) {
        let resume = self.resume.lock();
        // the chunks are in the order of their flag sets, and of their numbers within one
        for set in chunks.chunk_by_mut(|a, b| flag_set_of(a) == flag_set_of(b)) {
            let from = set
                .first()
                .and_then(flag_set_of)
                .and_then(|name| resume.chunk.get(name));
            if let Some(&from) = from {
                let at = set.partition_point(|chunk| chunk.index < from);
                set.rotate_left(at);
            }
        }
        let Some(from) = resume.set.as_deref() else {
            return;
        };
        let at = chunks.partition_point(|chunk| flag_set_of(chunk).is_some_and(|set| set < from));
        drop(resume);
        chunks.rotate_left(at);
    }

    /// Keep what `/info` says of a flush, and tell the operator when the exporter starts to fail and when it works
    /// again (Go `logFailure`, `failures.end`): one line for each change, not one for each failure.
    fn note(&self, failed: bool, unreached: bool, pass: &Pass, dropped: bool) {
        if failed {
            self.stats.failed.fetch_add(1, Ordering::Relaxed);
        }
        // a stop at shutdown that cut the flush says nothing of the store: no failure is told or ended by it, and
        // what `/info` says of the last flush stands. A failure that the stop did not cause, and counts given up for
        // good, are told all the same.
        if pass.cut && pass.failure == Failure::None && !dropped {
            return;
        }
        let timed_out = pass.timed_out() || pass.cut_short;
        self.timed_out.store(timed_out, Ordering::Relaxed);
        self.last_failed.store(failed, Ordering::Relaxed);
        self.refused_read_only
            .store(pass.read_only, Ordering::Relaxed);
        if failed {
            self.failed_now();
        }
        if !unreached {
            if pass.cut {
                return;
            }
            // refused counts alone fail a flush but the store answers: they have their own lines
            let ended = self.outage.lock().take();
            if let Some(ended) = ended.filter(|ended| ended.told) {
                tracing::info!(
                    exporter = %self.name,
                    failed_flushes = ended.flushes,
                    failed_for_seconds = ended.since.elapsed().as_secs(),
                    "the exporter exports again: the failure that was logged has ended"
                );
            }
            return;
        }
        // a refusal as read-only has its own warning; a later failure of another kind is told here
        if !self.first_to_tell(pass.read_only) {
            return;
        }
        let class = if timed_out { "timeout" } else { "other" };
        // with `onExhausted: drop` a flush that runs out of time between two batches keeps them: nothing was dropped
        match self.settings.retry.on_exhausted {
            OnExhausted::Drop if dropped => tracing::warn!(
                exporter = %self.name,
                class,
                "a batch is dropped: the export failed through every attempt"
            ),
            OnExhausted::Keep | OnExhausted::Drop => tracing::warn!(
                exporter = %self.name,
                class,
                "a batch is kept for the next flush: the export failed through every attempt"
            ),
        }
    }

    /// Count one more failed flush of the failure that goes on; true when its warning is to be told now.
    fn first_to_tell(&self, told_elsewhere: bool) -> bool {
        let mut held = self.outage.lock();
        let outage = held.get_or_insert_with(|| Outage {
            since: Instant::now(),
            flushes: 0,
            told: false,
        });
        outage.flushes = outage.flushes.saturating_add(1);
        let tell = !outage.told && !told_elsewhere;
        outage.told |= tell;
        drop(held);
        tell
    }

    /// No further attempt in this flush: keep the chunk owed (one whose answer was lost is parked, never resent before
    /// the store is asked) or drop it. `onExhausted` speaks only when the retries ran out: a flush that ran out of
    /// time keeps the chunk (Go `exportBatch`: a wait that the end of the flush stops returns the failure). A parked
    /// or skipped chunk lets the flush go on with the other flag sets; a deadline stop ends it.
    fn give_up(
        &self,
        chunk: &[UsageRecord],
        total: i64,
        lost: Option<AttemptId>,
        exhausted: Exhausted,
    ) -> Sent {
        let on_exhausted = match exhausted {
            Exhausted::Retries | Exhausted::RetriesAtDeadline => self.settings.retry.on_exhausted,
            Exhausted::Deadline => OnExhausted::Keep,
        };
        match on_exhausted {
            OnExhausted::Keep => {
                if let Some(attempt) = lost {
                    let flag_set = chunk.first().map(|r| r.flag_set.clone());
                    let mut parked = self.parked.lock();
                    parked.push(Parked {
                        attempt,
                        flag_set: flag_set.unwrap_or_default(),
                        records: chunk.to_vec(),
                    });
                    self.release(chunk);
                    drop(parked);
                    return Sent::Parked;
                }
                self.hand_back([chunk]);
                match exhausted {
                    Exhausted::Retries => Sent::Skipped,
                    Exhausted::RetriesAtDeadline | Exhausted::Deadline => Sent::Stop,
                }
            }
            OnExhausted::Drop => {
                if let Some(attempt) = lost {
                    // the counts are given up: the sink forgets the attempt
                    self.sink.abandon(attempt);
                    self.stats.lost.fetch_add(total, Ordering::Relaxed);
                }
                self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                Sent::GivenUp
            }
        }
    }

    /// One try of one chunk: the question about an attempt whose answer was lost, then the write unless that attempt
    /// may still apply. `Ok` when the chunk is settled and counted.
    async fn try_once(
        &self,
        chunk: &[UsageRecord],
        index: usize,
        (lost, ask_until): (&mut Option<AttemptId>, &mut Option<Instant>),
        pass: &mut Pass,
    ) -> Result<(), UsageError> {
        let mut failed = UsageError::Unavailable;
        if let Some(id) = *lost {
            let until = *ask_until.get_or_insert_with(|| pass.half());
            match self.settle(id, until, pass).await {
                Settlement::Applied => {
                    self.accepted(chunk);
                    return Ok(());
                }
                Settlement::Expired => {
                    self.unconfirmed(chunk);
                    return Ok(());
                }
                Settlement::NotApplied => *lost = None,
                Settlement::Unknown => failed = UsageError::Lost(id),
            }
        }
        if lost.is_none() {
            let overrun = pass.deadline.checked_add(OVERRUN).unwrap_or(pass.deadline);
            let write = self.sink.export_by(chunk, index, pass.deadline);
            match tokio::time::timeout_at(overrun, write)
                .await
                .unwrap_or(Err(UsageError::Unavailable))
            {
                Ok(()) => {
                    self.accepted(chunk);
                    return Ok(());
                }
                Err(err) => failed = err,
            }
        }
        Err(failed)
    }

    /// Stop the flush for a store that takes no writes: the chunk goes back and is owed.
    fn stop_read_only(&self, chunk: &[UsageRecord], pass: &mut Pass) -> Sent {
        self.stats.read_only.fetch_add(1, Ordering::Relaxed);
        if !self.read_only.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                exporter = %self.name,
                "the usage exporter's connection points at a read-only endpoint (a replica): nothing is written; point the exporter's connection at a writable endpoint; counts stay owed until then"
            );
        }
        self.hand_back([chunk]);
        pass.read_only = true;
        pass.fail_if(true);
        Sent::Stop
    }

    /// Waits before the next retry unless the retry budget, deadline, or shutdown ended retries.
    async fn wait_retry(
        &self,
        waiter: &dyn Waiter,
        pass: &mut Pass,
        attempt: u32,
        backoff: Duration,
    ) -> Option<Exhausted> {
        let retry = self.settings.retry;
        // the time the flush has run, or its waits when the waiter takes none
        let elapsed = pass.started.elapsed().max(pass.slept);
        let spent =
            attempt >= retry.max_attempts || elapsed.saturating_add(backoff) > retry.max_elapsed;
        let no_time = Instant::now()
            .checked_add(backoff)
            .is_none_or(|at| at >= pass.deadline);
        if spent || no_time || pass.stopped() {
            // neither the retries nor the time are over: the stop alone ends them
            let by_stop = !spent && !no_time;
            pass.cut |= by_stop;
            pass.fail_if(!by_stop);
            tracing::debug!(exporter = %self.name, attempts = attempt, "the usage store is unavailable: retries are over");
            return Some(Exhausted::of(spent, pass.over()));
        }
        if !pass.wait(waiter, backoff).await {
            pass.cut = true;
            return Some(Exhausted::Deadline);
        }
        pass.slept = pass.slept.saturating_add(backoff);
        None
    }

    /// Handles a terminal or retryable chunk failure inside `send`.
    fn send_once_outcome(
        &self,
        chunk: &[UsageRecord],
        total: i64,
        failed: UsageError,
        pass: &mut Pass,
    ) -> Sent {
        match failed {
            UsageError::ReadOnly => self.stop_read_only(chunk, pass),
            UsageError::PartlyRefused(lost) => {
                // applied: never sent again; only the refused uses are lost
                let lost = lost.clamp(0, total);
                self.stats.dropped.fetch_add(lost, Ordering::Relaxed);
                self.stats.lost.fetch_add(lost, Ordering::Relaxed);
                self.note_written(total.saturating_sub(lost));
                tracing::warn!(exporter = %self.name, lost, "the usage store refused some counts of an applied batch for good: those are dropped");
                Sent::Done
            }
            UsageError::Refused => {
                self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                self.stats.lost.fetch_add(total, Ordering::Relaxed);
                tracing::warn!(exporter = %self.name, "the usage store refused a batch for good: its counts are dropped");
                Sent::Done
            }
            UsageError::Unavailable | UsageError::Lost(_) => Sent::Stop,
        }
    }

    /// Send one chunk with the retry. Says whether the flush goes on (`Done`), goes on without this flag set (`Parked`/`Skipped`) or stops (`Stop`: the chunk and the rest stay owed).
    ///
    /// A chunk whose answer was lost is never sent again before the store is asked whether it was applied
    /// ([`UsageSink::settle`], Go `resolve`).
    async fn send(
        &self,
        chunk: &[UsageRecord],
        index: usize,
        waiter: &dyn Waiter,
        pass: &mut Pass,
    ) -> Sent {
        let retry = self.settings.retry;
        let total: i64 = chunk.iter().map(|r| r.count).fold(0, i64::saturating_add);
        let mut backoff = retry.initial_backoff;
        let mut attempt: u32 = 1;
        let mut lost: Option<AttemptId> = None;
        // all questions about this chunk share one part of the time
        let mut ask_until = None;
        loop {
            let Err(failed) = self
                .try_once(chunk, index, (&mut lost, &mut ask_until), pass)
                .await
            else {
                return Sent::Done;
            };
            if !matches!(failed, UsageError::Unavailable | UsageError::Lost(_)) {
                return self.send_once_outcome(chunk, total, failed, pass);
            }
            if let UsageError::Lost(id) = failed {
                lost = Some(id);
            }
            if let Some(exhausted) = self.wait_retry(waiter, pass, attempt, backoff).await {
                return self.give_up(chunk, total, lost, exhausted);
            }
            backoff = backoff.saturating_mul(2).min(retry.max_backoff);
            attempt = attempt.saturating_add(1);
        }
    }
}

impl ExporterStatus for Flusher {
    fn state(&self) -> ExporterState {
        Self::state(self)
    }

    fn counts(&self) -> ExporterCounts {
        let stats = self.stats();
        ExporterCounts {
            flushes: stats.flushes(),
            chunks: stats.chunks(),
            written: stats.written(),
            read_only: stats.read_only(),
        }
    }

    fn open_attempts(&self) -> usize {
        Self::open_attempts(self)
    }
}

impl Flusher {
    fn note_written(&self, written: i64) {
        self.stats.chunks.fetch_add(1, Ordering::Relaxed);
        self.stats.written.fetch_add(written, Ordering::Relaxed);
        if !self.delivered.swap(true, Ordering::Relaxed) {
            tracing::info!(exporter = %self.name, events = written, "the exporter delivered its first batch");
        }
        if self.read_only.swap(false, Ordering::Relaxed) {
            tracing::info!(exporter = %self.name, "the usage exporter's store accepts writes again");
        }
    }

    fn accepted(&self, records: &[UsageRecord]) {
        let total: i64 = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.note_written(total);
    }

    /// The marker of a lost answer is gone and old: not sent again, counted as dropped (Go `settleEarlier`).
    fn unconfirmed(&self, records: &[UsageRecord]) {
        let total: i64 = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.stats.dropped.fetch_add(total, Ordering::Relaxed);
        self.stats.lost.fetch_add(total, Ordering::Relaxed);
        tracing::warn!(exporter = %self.name, "the outcome of a usage batch is unknown and its delivery marker is gone: not sent again, counted as dropped");
    }
}
