//! The usage flusher: on every tick it folds the ledger into the counts it owes, cuts them into chunks of
//! [`FLAGS_PER_CHUNK`] flags of one flag set and hands each chunk to the [`UsageSink`].
//!
//! Mirrors semaphore `exporter/kvusage`: `FlagsPerTransaction` (the cut), `judge.go` `readOnlyVerdict` and
//! `engine.go` `noteReadOnly` (a refusal with `READONLY` stops the flush, is told once, and the counts stay owed: they
//! wait until the endpoint accepts writes), the retry settings of the exporter entry (`retry`, `onExhausted`: keep or
//! drop) and the drain at shutdown (one last flush inside `drainTimeout`).

use crate::trace::{self, Component, SharedTracer};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;
use tracing::Instrument;

use jiff::Timestamp;
use semaffore_eval::Clock;
use tokio::{
    sync::{Notify, watch},
    time::Instant,
};

use crate::{
    poll::Waiter,
    usage::{AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink},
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

/// What `/info` says of the exporter (semaphore `ExporterInfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExporterState {
    /// The exporter of the bootstrap file.
    pub name: String,
    /// The kind of its sink.
    pub kind: &'static str,
    /// The class of the last flush that had something to send: `none`, `readOnly`, `timeout`, `other` or `panic`.
    pub last_error: &'static str,
    /// When that flush ended; none while [`Self::last_error`] is `none`.
    pub last_error_at: Option<Timestamp>,
    /// Flushes that failed.
    pub flush_failures: u64,
    /// Records taken from the ledger and not written yet.
    pub queued: u64,
    /// Uses refused by the store for good, or sent and never confirmed.
    pub usage_lost: i64,
    /// Every use given up for good: those of [`Self::usage_lost`], those over the bound of the owed records and those
    /// of retries that are over with `onExhausted: drop`.
    pub usage_dropped: i64,
    /// The store refuses writes.
    pub read_only: bool,
    /// `running` while the task of the flusher lives, else `stopped` (semaphore `StateRunning`, `StateStopped`).
    pub state: &'static str,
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

    fn owed(&self) -> MutexGuard<'_, Owed> {
        self.owed.lock().unwrap_or_else(PoisonError::into_inner)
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
        let mut owed = self.owed();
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
        self.queues
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(queue);
    }

    fn remove(&self, queue: &Arc<Queue>) {
        self.queues
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|other| !Arc::ptr_eq(other, queue));
    }

    /// Drain the ledger into every queue. The lock is held over both, so a flusher that drains after another one
    /// finds the records of that drain in its queue. It only guards memory: no store is waited for under it.
    ///
    /// A queue other than the one of the flusher that drains (`own`, which takes its records right after) is told when
    /// it has enough to flush early.
    fn deliver(&self, own: &Arc<Queue>, clock: Option<&(dyn Clock + Send + Sync)>) {
        let queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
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
    /// The store cannot take more now: the flush stops.
    Stop,
    /// The retries are over and the counts were dropped (`onExhausted: drop`); the flush goes on.
    GivenUp,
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
}

impl Pass {
    fn over(&self) -> bool {
        Instant::now() >= self.deadline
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

    /// A flusher of the same ledger as this one, for one more exporter: from now on every drain of the ledger goes to
    /// both.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{FlushSettings, Flusher, UsageLedger};
    /// # use semaffore_core::{BoxFuture, UsageError, UsageRecord, UsageSink};
    /// # struct Discard;
    /// # impl UsageSink for Discard {
    /// #     fn export<'a>(
    /// #         &'a self,
    /// #         _: &'a [UsageRecord],
    /// #         _: usize,
    /// #     ) -> BoxFuture<'a, Result<(), UsageError>> {
    /// #         Box::pin(async { Ok(()) })
    /// #     }
    /// #     fn kind(&self) -> &'static str {
    /// #         "discard"
    /// #     }
    /// # }
    /// let first = Flusher::new("a", Arc::new(UsageLedger::new()), Arc::new(Discard), FlushSettings::default());
    /// let second = first.another("b", Arc::new(Discard), FlushSettings::default());
    /// assert_eq!(second.state().name, "b");
    /// ```
    #[must_use]
    pub fn another(&self, name: &str, sink: Arc<dyn UsageSink>, settings: FlushSettings) -> Self {
        Self::joined(name, Arc::clone(&self.fanout), sink, settings)
    }

    fn joined(
        name: &str,
        fanout: Arc<Fanout>,
        sink: Arc<dyn UsageSink>,
        settings: FlushSettings,
    ) -> Self {
        let queue = Queue::new(name, &settings);
        fanout.add(Arc::clone(&queue));
        Self {
            name: name.to_owned(),
            fanout,
            stats: Arc::clone(&queue.stats),
            queue,
            sink,
            settings,
            seen_dropped: AtomicI64::new(0),
            parked: Mutex::new(Vec::new()),
            read_only: AtomicBool::new(false),
            delivered: AtomicBool::new(false),
            slow: Mutex::default(),
            in_flight: AtomicI64::new(0),
            in_flight_records: AtomicU64::new(0),
            last_failed: AtomicBool::new(false),
            timed_out: AtomicBool::new(false),
            last_error_at: Mutex::new(None),
            clock: None,
            outage: Mutex::new(None),
            early_pause: Mutex::default(),
            resume: Mutex::default(),
            refused_read_only: AtomicBool::new(false),
            panicked: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            tracer: OnceLock::new(),
        }
    }

    /// The clock of the flusher: it bounds the last use of the flags at a drain (see [`UsageLedger::drain_at`]) and
    /// dates what `/info` says of a failure; without one there is no bound and no time is reported.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock + Send + Sync>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Start a background root span for each flush (`exporter flush`); the first tracer set stays.
    pub fn set_tracer(&self, tracer: SharedTracer) {
        let _ = self.tracer.set(tracer);
    }

    /// The task that runs [`Flusher::run`] caught a panic of it and will run it again.
    ///
    /// The counts that were in hand are given up, never sent again, so that no use is counted twice; what is owed,
    /// parked or still in the ledger stays.
    pub fn recover(&self) {
        let total = self.in_flight.swap(0, Ordering::Relaxed);
        self.in_flight_records.store(0, Ordering::Relaxed);
        self.stats.dropped.fetch_add(total, Ordering::Relaxed);
        // counted as a failure here, so the next flush does not count it again
        self.seen_dropped.fetch_add(total, Ordering::Relaxed);
        self.stats.lost.fetch_add(total, Ordering::Relaxed);
        self.panicked.store(true, Ordering::Relaxed);
        self.stats.failed.fetch_add(1, Ordering::Relaxed);
        self.failed_now();
    }

    fn failed_now(&self) {
        *self
            .last_error_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = self.clock.as_ref().map(|clock| clock.now());
    }

    /// The task of the flusher ended: the state of the exporter says `stopped` from now on.
    pub fn stopped(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }

    /// The counters.
    #[must_use]
    pub fn stats(&self) -> Arc<FlushStats> {
        Arc::clone(&self.stats)
    }

    /// The writes of the sink whose answer was lost and that are not yet settled, see [`UsageSink::open_attempts`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{FlushSettings, Flusher, UsageLedger};
    /// use semaffore_testhelpers::MemoryUsageSink;
    ///
    /// let sink = Arc::new(MemoryUsageSink::default());
    /// let flusher = Flusher::new("usage", Arc::new(UsageLedger::new()), sink, FlushSettings::default());
    /// assert_eq!(flusher.open_attempts(), 0);
    /// ```
    #[must_use]
    pub fn open_attempts(&self) -> usize {
        self.sink.open_attempts()
    }

    /// The settings the flusher was built with: what the `retry` block and the other keys of the exporter entry came
    /// to, so that an operator's values can be checked without a store that fails.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{FlushSettings, Flusher, RetrySettings};
    /// use semaffore_core::{UsageError, UsageLedger, UsageRecord, UsageSink};
    /// # use semaffore_core::BoxFuture;
    /// # struct Discard;
    /// # impl UsageSink for Discard {
    /// #     fn export<'a>(
    /// #         &'a self,
    /// #         _: &'a [UsageRecord],
    /// #         _: usize,
    /// #     ) -> BoxFuture<'a, Result<(), UsageError>> {
    /// #         Box::pin(async { Ok(()) })
    /// #     }
    /// #     fn kind(&self) -> &'static str {
    /// #         "discard"
    /// #     }
    /// # }
    ///
    /// let settings = FlushSettings {
    ///     retry: RetrySettings {
    ///         max_attempts: 7,
    ///         ..RetrySettings::default()
    ///     },
    ///     ..FlushSettings::default()
    /// };
    /// // `Discard` is a `UsageSink` that drops what it is given
    /// let flusher = Flusher::new("usage", Arc::new(UsageLedger::new()), Arc::new(Discard), settings);
    /// assert_eq!(flusher.settings(), settings);
    /// ```
    #[must_use]
    pub const fn settings(&self) -> FlushSettings {
        self.settings
    }

    /// The uses that are owed: taken from the ledger and not yet written, including those of a flush that was cut off.
    #[must_use]
    pub fn owed_count(&self) -> i64 {
        let owed = self.queue.owed();
        let parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        parked
            .iter()
            .flat_map(|p| p.records.iter())
            .map(|r| r.count)
            .fold(
                owed.total()
                    .saturating_add(self.in_flight.load(Ordering::Relaxed)),
                i64::saturating_add,
            )
    }

    /// The state of the exporter, as of now.
    #[must_use]
    pub fn state(&self) -> ExporterState {
        // both held: a record moves from the flush to one of them under its lock, so it is seen once
        let owed = self.queue.owed();
        let parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = parked
            .iter()
            .fold(owed.len(), |n, chunk| n.saturating_add(chunk.records.len()));
        let queued = u64::try_from(kept)
            .unwrap_or(u64::MAX)
            .saturating_add(self.in_flight_records.load(Ordering::Relaxed));
        drop(parked);
        drop(owed);
        let read_only = self.read_only.load(Ordering::Relaxed);
        let last_error = match (
            self.panicked.load(Ordering::Relaxed),
            self.last_failed.load(Ordering::Relaxed),
            self.refused_read_only.load(Ordering::Relaxed),
        ) {
            (true, ..) => "panic",
            (false, false, _) => "none",
            (false, true, true) => "readOnly",
            (false, true, false) if self.timed_out.load(Ordering::Relaxed) => "timeout",
            (false, true, false) => "other",
        };
        let last_error_at = *self
            .last_error_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ExporterState {
            name: self.name.clone(),
            kind: self.sink.kind(),
            last_error,
            last_error_at: last_error_at.filter(|_| last_error != "none"),
            flush_failures: self.stats.failed_flushes(),
            state: if self.stopped.load(Ordering::Relaxed) {
                "stopped"
            } else {
                "running"
            },
            queued,
            usage_lost: self.stats.lost.load(Ordering::Relaxed),
            usage_dropped: self.stats.dropped.load(Ordering::Relaxed),
            read_only,
        }
    }

    /// The window of the last flush at shutdown (`drainTimeout`).
    #[must_use]
    pub const fn drain_timeout(&self) -> Duration {
        self.settings.drain_timeout
    }

    /// Flush on every tick of `waiter` until `stop` turns true, then once more inside `drainTimeout`.
    ///
    /// Between two ticks, an exporter for which the drain of another one leaves `maxEventInMemory` records waiting
    /// sends what it has queued at once, without draining the ledger (Go `triggerFlushes`).
    pub async fn run(&self, waiter: &dyn Waiter, mut stop: watch::Receiver<bool>) {
        let _ledger = KeepLedger(self);
        // a stop is a state: one asked before this run, seen or not, goes straight to the last flush
        // held over the early flushes, which do not move the next tick
        let mut tick = waiter.wait(self.settings.interval);
        while !*stop.borrow() {
            tokio::select! {
                // a stop first: an early flush taken beside it has the whole flush timeout, and the drain window
                // could cut the task before its last flush
                biased;
                _ = stop.changed() => break,
                () = &mut tick => {
                    self.flush(waiter).await;
                    tick = waiter.wait(self.settings.interval);
                }
                () = self.queue.early.notified() => self.flush_early(waiter).await,
            }
        }
        // the drain window bounds the last flush and so the shares of it (Go `flushLast`: the context of Stop)
        let window = self.settings.drain_timeout;
        let last = async {
            self.flush_within(waiter, self.settings.timeout.min(window), true)
                .await;
            self.sink.finish().await;
        };
        let _ = tokio::time::timeout(window, last).await;
    }

    /// The flush that `maxEventInMemory` asks for. After one that did not send everything, none starts for a while: a
    /// store that fails is not asked again at every drain (Go `flushNow`, `flushPause`).
    async fn flush_early(&self, waiter: &dyn Waiter) {
        // a tick may have sent them meanwhile
        if self.queue.owed().len() < self.queue.early_at {
            return;
        }
        {
            let mut pause = self
                .early_pause
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            if pause.1.is_some_and(|until| now < until) {
                return;
            }
            // set before the flush, so that one that panics pauses too
            let failures = pause.0.saturating_add(1);
            *pause = (failures, now.checked_add(self.early_pause_after(failures)));
        }
        let failed = self
            .flush_within(waiter, self.settings.timeout, false)
            .await;
        let mut pause = self
            .early_pause
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // the pause counts from the failure, however long the store took to fail (Go `pauseUntil`)
        *pause = if failed {
            let until = Instant::now().checked_add(self.early_pause_after(pause.0));
            (pause.0, until)
        } else {
            (0, None)
        };
    }

    /// How long no early flush starts after the `failures`th failed one in a row (Go `flushPause`).
    fn early_pause_after(&self, failures: u32) -> Duration {
        let doubled = EARLY_PAUSE.saturating_mul(2_u32.saturating_pow(failures.saturating_sub(1)));
        doubled.min(self.settings.retry.max_backoff.max(EARLY_PAUSE))
    }

    /// The owed counts and, with `drain`, those of the ledger, within the bound, in hand from here on: a panic before
    /// they are sent finds them in the in-flight totals.
    fn take_owed(&self, drain: bool) -> Vec<UsageRecord> {
        if drain {
            self.fanout.deliver(&self.queue, self.clock.as_deref());
        }
        let mut owed = self.queue.owed();
        // re-armed only when the owed records are strictly under the bound: an episode that ends at exactly the bound
        // and goes over again is the same episode
        if owed.len() < self.queue.bound {
            self.queue.over_bound.store(false, Ordering::Relaxed);
        }
        // under the lock: `state` sees each record either owed or in flight
        self.in_flight_records.store(
            u64::try_from(owed.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.in_flight.store(owed.total(), Ordering::Relaxed);
        owed.take()
    }

    /// Keep records of the flush that runs: they leave the in-flight count under the lock that makes them owed, so a
    /// concurrent [`Flusher::owed_count`] sees them once.
    fn hand_back<'a>(&self, chunks: impl IntoIterator<Item = &'a [UsageRecord]>) {
        let mut owed = self.queue.owed();
        for records in chunks {
            owed.extend(records.iter().cloned());
            self.release(records);
        }
        // once, however many chunks: a trim sorts all that is owed
        self.queue.trim(&mut owed);
        drop(owed);
    }

    fn release(&self, records: &[UsageRecord]) {
        let total = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.in_flight.fetch_sub(total, Ordering::Relaxed);
        let count = u64::try_from(records.len()).unwrap_or(u64::MAX);
        self.in_flight_records.fetch_sub(count, Ordering::Relaxed);
    }

    /// The chunks whose answer was lost in an earlier flush: ask the store before anything of their flag set is sent.
    /// Returns the flag sets that still cannot be settled: those send nothing in this flush, the others do.
    async fn settle_parked(&self, pass: &mut Pass) -> BTreeSet<String> {
        // a chunk leaves `parked` only with its answer: a flush cut while the store is asked still owes it
        let asked: Vec<(AttemptId, String)> = self
            .parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|chunk| (chunk.attempt, chunk.flag_set.clone()))
            .collect();
        let mut blocked = BTreeSet::new();
        let until = pass.half();
        let mut left = asked.len();
        for (attempt, flag_set) in asked {
            // a share for each: a question that gets no answer does not keep the others from being asked
            let settlement = self.settle(attempt, share(until, left), pass).await;
            left = left.saturating_sub(1);
            if settlement == Settlement::Unknown {
                blocked.insert(flag_set);
                continue;
            }
            match settlement {
                Settlement::Applied => {
                    if let Some(chunk) = self.unpark(attempt) {
                        self.accepted(&chunk.records);
                    }
                }
                Settlement::Expired => {
                    if let Some(chunk) = self.unpark(attempt) {
                        self.unconfirmed(&chunk.records);
                    }
                }
                Settlement::NotApplied => self.owe_parked(attempt),
                Settlement::Unknown => {}
            }
        }
        blocked
    }

    /// Ask the store about a lost answer, no longer than to `until`.
    async fn settle(&self, attempt: AttemptId, until: Instant, pass: &mut Pass) -> Settlement {
        if Instant::now() >= until {
            return Settlement::Unknown;
        }
        if let Ok(settlement) = tokio::time::timeout_at(until, self.sink.settle(attempt)).await {
            settlement
        } else {
            pass.cut_short = true;
            Settlement::Unknown
        }
    }

    fn unpark(&self, attempt: AttemptId) -> Option<Parked> {
        let mut parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        let at = parked.iter().position(|chunk| chunk.attempt == attempt)?;
        Some(parked.remove(at))
    }

    /// A parked chunk that was not applied is owed again. It moves under the lock of `owed`, taken first as in
    /// [`Flusher::state`], so that a concurrent reader sees its records once.
    fn owe_parked(&self, attempt: AttemptId) {
        let mut owed = self.queue.owed();
        if let Some(chunk) = self.unpark(attempt) {
            owed.extend(chunk.records);
            self.queue.trim(&mut owed);
        }
        drop(owed);
    }

    fn accepted(&self, records: &[UsageRecord]) {
        let total: i64 = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.stats.chunks.fetch_add(1, Ordering::Relaxed);
        self.stats.written.fetch_add(total, Ordering::Relaxed);
        if !self.delivered.swap(true, Ordering::Relaxed) {
            tracing::info!(exporter = %self.name, events = total, "the exporter delivered its first batch");
        }
        if self.read_only.swap(false, Ordering::Relaxed) {
            tracing::info!(exporter = %self.name, "the usage exporter's store accepts writes again");
        }
    }

    /// The marker of a lost answer is gone and old: not sent again, counted as dropped (Go `settleEarlier`).
    fn unconfirmed(&self, records: &[UsageRecord]) {
        let total: i64 = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.stats.dropped.fetch_add(total, Ordering::Relaxed);
        self.stats.lost.fetch_add(total, Ordering::Relaxed);
        tracing::warn!(exporter = %self.name, "the outcome of a usage batch is unknown and its delivery marker is gone: not sent again, counted as dropped");
    }

    /// One flush: the lost answers of before, then the counts owed and the ledger, in chunks of one flag set.
    pub async fn flush(&self, waiter: &dyn Waiter) {
        self.flush_within(waiter, self.settings.timeout, true).await;
    }

    /// [`Flusher::flush`] that has `bound` for all of it and drains the ledger only with `drain`. True when it did not
    /// send all it was to send.
    async fn flush_within(&self, waiter: &dyn Waiter, bound: Duration, drain: bool) -> bool {
        let mut span = trace::BackgroundSpan::start(
            self.tracer.get(),
            Component::Exporter,
            "flush",
            "flush failed",
        );
        if span.is_recording() {
            span.set(
                "semaphore.exporter.name",
                trace::Attr::Str(self.name.clone()),
            );
            span.set(
                "semaphore.exporter.kind",
                trace::Attr::Str(self.sink.kind().to_owned()),
            );
            span.set("semaphore.exporter.events", trace::Attr::Int(0));
        }
        // the lines of this flush carry the IDs of its span
        let link = span.trace().link();
        let (failed, unreached) = self
            .flush_once(waiter, (bound, drain), &mut span)
            .instrument(trace::ids_span(link))
            .await;
        span.finish(failed);
        unreached
    }

    /// Whether the flush failed: a store that cannot take more, a chunk parked, or counts dropped (Go `flushSpan.end`:
    /// a failed flush is an error status), and whether it did not send all it was to send.
    async fn flush_once(
        &self,
        waiter: &dyn Waiter,
        (bound, drain): (Duration, bool),
        span: &mut trace::BackgroundSpan,
    ) -> (bool, bool) {
        self.stats.flushes.fetch_add(1, Ordering::Relaxed);
        let dropped_before = self.stats.dropped.load(Ordering::Relaxed);
        let started = Instant::now();
        let mut pass = Pass {
            started,
            deadline: started.checked_add(bound).unwrap_or(started),
            slept: Duration::ZERO,
            cut_short: false,
            read_only: false,
        };
        // a flush that only settles lost answers asks the store too
        let had_parked = !self
            .parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty();
        let mut blocked = self.settle_parked(&mut pass).await;
        // a flag set whose lost answer the store could not settle sends nothing now: the flush did not do its work, even
        // when no new count of that set is owed
        let mut unreached = !blocked.is_empty();
        // the ledger is drained on every flush that is not early, whatever is parked
        let owed = self.take_owed(drain);
        let event_count = i64::try_from(owed.len()).unwrap_or(i64::MAX);
        span.set_with("semaphore.exporter.events", || {
            trace::Attr::Int(event_count)
        });
        let mut chunks = cut(owed);
        self.start_where_cut(&mut chunks);
        self.slow_last(&mut chunks);
        let asked = had_parked || !chunks.is_empty();
        unreached |= self
            .send_all(&chunks, &mut blocked, waiter, &mut pass)
            .await;
        let dropped_now = self.stats.dropped.load(Ordering::Relaxed);
        let dropped = dropped_now > dropped_before;
        let unseen = dropped_now > self.seen_dropped.swap(dropped_now, Ordering::Relaxed);
        self.in_flight.store(0, Ordering::Relaxed);
        self.in_flight_records.store(0, Ordering::Relaxed);
        let failed = unreached || unseen;
        self.panicked.store(false, Ordering::Relaxed);
        // a flush with nothing to send did not ask the store: what the last one found still stands
        if asked || failed {
            self.note(failed, unreached, &pass, dropped);
        }
        (failed, unreached)
    }

    /// Go `sendOrder`: the flag sets whose write ran out a flush go after the others.
    fn slow_last(&self, chunks: &mut [Chunk]) {
        let slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        chunks.sort_by_key(|chunk| flag_set_of(chunk).is_some_and(|set| slow.contains(set)));
    }

    /// Go `markSlow`, `settleSlow`: slow from a write that used a whole flush and was not done, until one is done.
    /// A set that was cut after writes of this flush keeps its turn.
    fn judge_slow(&self, flag_set: Option<&str>, done: bool, alone: bool, pass: &Pass) {
        let Some(set) = flag_set else {
            return;
        };
        let mut slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        if done {
            slow.remove(set);
        } else if alone && pass.over() {
            slow.insert(set.to_owned());
        }
    }

    /// Send the chunks in order, but none of a `blocked` flag set, and hand back what was not sent. True when the
    /// flush did not do all its work.
    async fn send_all(
        &self,
        chunks: &[Chunk],
        blocked: &mut BTreeSet<String>,
        waiter: &dyn Waiter,
        pass: &mut Pass,
    ) -> bool {
        let mut unreached = false;
        let mut stopped_at = chunks.len();
        let mut resume =
            std::mem::take(&mut *self.resume.lock().unwrap_or_else(PoisonError::into_inner));
        resume.set = None;
        let mut cut = false;
        // the flag set that was sent first: it had the flush to itself
        let mut first: Option<&str> = None;
        let mut written = false;
        // the chunks of the sets that are blocked already go back at once; those found on the way, with the rest
        let held = |chunk: &&Chunk| flag_set_of(chunk).is_some_and(|set| blocked.contains(set));
        self.hand_back(chunks.iter().filter(held).map(|c| c.records.as_slice()));
        let at_start = blocked.clone();
        let mut later: Vec<&[UsageRecord]> = Vec::new();
        for (position, chunk) in chunks.iter().enumerate() {
            let flag_set = flag_set_of(chunk);
            if flag_set.is_some_and(|set| blocked.contains(set)) {
                if !flag_set.is_some_and(|set| at_start.contains(set)) {
                    later.push(&chunk.records);
                }
                continue;
            }
            // the time of the flush is over: this chunk and the rest were not sent and stay owed
            if pass.over() {
                unreached = true;
                stopped_at = position;
                cut = true;
                resume.cut_at(chunk, go_first(chunks, position, first == flag_set));
                break;
            }
            let first = *first.get_or_insert_with(|| flag_set.unwrap_or_default());
            let had_the_flush = flag_set == Some(first);
            let sent = self.send(&chunk.records, chunk.index, waiter, pass).await;
            let done = matches!(sent, Sent::Done);
            self.judge_slow(flag_set, done, had_the_flush && !written, pass);
            written |= done;
            match sent {
                Sent::Done => self.release(&chunk.records),
                Sent::GivenUp => {
                    unreached = true;
                    self.release(&chunk.records);
                }
                // the chunk is parked: its flag set sends nothing more in this flush, the others go on (Go `round`)
                Sent::Parked => {
                    unreached = true;
                    blocked.extend(flag_set.map(str::to_owned));
                    if pass.over() {
                        cut = true;
                        resume.cut_at(chunk, go_first(chunks, position, had_the_flush));
                    }
                }
                Sent::Stop => {
                    unreached = true;
                    stopped_at = position.saturating_add(1);
                    let turn = had_the_flush || !pass.over();
                    cut = true;
                    resume.cut_at(chunk, go_first(chunks, position, turn));
                    break;
                }
            }
        }
        self.keep_resume(resume, cut);
        later.extend(
            chunks
                .iter()
                .skip(stopped_at)
                .filter(|chunk| !flag_set_of(chunk).is_some_and(|set| at_start.contains(set)))
                .map(|chunk| chunk.records.as_slice()),
        );
        self.hand_back(later);
        unreached
    }

    /// Keep where the next flush starts.
    fn keep_resume(&self, mut resume: Resume, cut: bool) {
        // nothing was cut: no flag set has a place to come back to
        if !cut {
            resume.chunk.clear();
        }
        *self.resume.lock().unwrap_or_else(PoisonError::into_inner) = resume;
    }

    /// Put the flag set the last flush did not get to first, and each flag set that was cut at the chunk it was cut
    /// at, so that a store too slow for all of them in one flush does not leave the same ones out every time.
    fn start_where_cut(&self, chunks: &mut [Chunk]) {
        let resume = self.resume.lock().unwrap_or_else(PoisonError::into_inner);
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
        let timed_out = pass.over() || pass.cut_short;
        self.timed_out.store(timed_out, Ordering::Relaxed);
        self.last_failed.store(failed, Ordering::Relaxed);
        self.refused_read_only
            .store(pass.read_only, Ordering::Relaxed);
        if failed {
            self.stats.failed.fetch_add(1, Ordering::Relaxed);
            self.failed_now();
        }
        if !unreached {
            // refused counts alone fail a flush but the store answers: they have their own lines
            let ended = self
                .outage
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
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
        let mut held = self.outage.lock().unwrap_or_else(PoisonError::into_inner);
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
    /// the store is asked) or drop it. `onExhausted` speaks only when the retries are `over`: a flush that ran out of
    /// time keeps the chunk (Go `exportBatch`: a wait that the end of the flush stops returns the failure). A parked
    /// chunk lets the flush go on with the other flag sets; any other keep stops it.
    fn give_up(
        &self,
        chunk: &[UsageRecord],
        total: i64,
        lost: Option<AttemptId>,
        over: bool,
    ) -> Sent {
        let on_exhausted = if over {
            self.settings.retry.on_exhausted
        } else {
            OnExhausted::Keep
        };
        match on_exhausted {
            OnExhausted::Keep => {
                if let Some(attempt) = lost {
                    let flag_set = chunk.first().map(|r| r.flag_set.clone());
                    let mut parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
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
                Sent::Stop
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
        Sent::Stop
    }

    /// Send one chunk with the retry. Says whether the flush goes on (`Done`), goes on without this flag set (`Parked`) or stops (`Stop`: the chunk and the rest stay owed).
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
            let tried = self
                .try_once(chunk, index, (&mut lost, &mut ask_until), pass)
                .await;
            let Err(failed) = tried else {
                return Sent::Done;
            };
            match failed {
                UsageError::ReadOnly => return self.stop_read_only(chunk, pass),
                UsageError::PartlyRefused(lost) => {
                    // applied: never sent again; only the refused uses are lost
                    let lost = lost.clamp(0, total);
                    self.stats.dropped.fetch_add(lost, Ordering::Relaxed);
                    self.stats.lost.fetch_add(lost, Ordering::Relaxed);
                    self.stats.chunks.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .written
                        .fetch_add(total.saturating_sub(lost), Ordering::Relaxed);
                    tracing::warn!(exporter = %self.name, lost, "the usage store refused some counts of an applied batch for good: those are dropped");
                    return Sent::Done;
                }
                UsageError::Refused => {
                    self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                    self.stats.lost.fetch_add(total, Ordering::Relaxed);
                    tracing::warn!(exporter = %self.name, "the usage store refused a batch for good: its counts are dropped");
                    return Sent::Done;
                }
                UsageError::Unavailable | UsageError::Lost(_) => {
                    if let UsageError::Lost(id) = failed {
                        lost = Some(id);
                    }
                    // the time the flush has run, or its waits when the waiter takes none
                    let elapsed = pass.started.elapsed().max(pass.slept);
                    let spent = attempt >= retry.max_attempts
                        || elapsed.saturating_add(backoff) > retry.max_elapsed;
                    let no_time = Instant::now()
                        .checked_add(backoff)
                        .is_none_or(|at| at >= pass.deadline);
                    if !spent && !no_time {
                        waiter.wait(backoff).await;
                        pass.slept = pass.slept.saturating_add(backoff);
                        backoff = backoff.saturating_mul(2).min(retry.max_backoff);
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    tracing::debug!(exporter = %self.name, attempts = attempt, "the usage store is unavailable: retries are over");
                    return self.give_up(chunk, total, lost, spent);
                }
            }
        }
    }
}
