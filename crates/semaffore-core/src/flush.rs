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
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tracing::Instrument;

use tokio::sync::watch;

use crate::{
    poll::Waiter,
    usage::{AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink},
};

/// Most flags of one flag set in one chunk, one `MULTI`/`EXEC` (Go `kvusage.FlagsPerTransaction`).
pub const FLAGS_PER_CHUNK: usize = 500;

/// Go `exporter.DefaultQueuedEventsFactor` and `DefaultMinQueuedEvents`.
const QUEUED_FACTOR: usize = 4;
const MIN_QUEUED: usize = 50_000;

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
    /// Longest total wait of the retries of one chunk.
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
    /// Go `maxEventInMemory`. It bounds the records kept owed only through [`Self::max_queued`].
    pub max_in_memory: usize,
    /// Most records kept owed, one for each flag and each drain (the Go relay queues one event for each of them); the
    /// oldest over it are dropped and counted. None: the larger of four times [`Self::max_in_memory`] and 50,000 (Go
    /// `exporter.Config.MaxQueuedEvents`).
    pub max_queued: Option<usize>,
    /// Retry of a chunk.
    pub retry: RetrySettings,
    /// Bound of the last flush at shutdown.
    pub drain_timeout: Duration,
}

impl Default for FlushSettings {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
            max_in_memory: 100_000,
            max_queued: None,
            retry: RetrySettings::default(),
            drain_timeout: Duration::from_secs(10),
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

    /// Uses lost for good (refused, retries over with `drop`, memory bound).
    #[must_use]
    pub fn dropped(&self) -> i64 {
        self.dropped.load(Ordering::Relaxed)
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
    /// The class of the last flush: `none`, `readOnly` or `other`.
    pub last_error: &'static str,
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

/// The counts owed, one record for each flag and each drain: each keeps the time of its own drain, so that an outage of
/// hours is written to the hours it happened in (Go queues one event for each drain).
type Owed = Vec<UsageRecord>;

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
}

/// When [`Flusher::run`] ends, also by an abort at shutdown: what the ledger still holds becomes owed, so the total the
/// shutdown reports counts it.
struct KeepLedger<'a>(&'a Flusher);

impl Drop for KeepLedger<'_> {
    fn drop(&mut self) {
        self.0.keep(&self.0.ledger.drain());
    }
}

/// Hands the counts of the ledger to a sink.
pub struct Flusher {
    name: String,
    ledger: Arc<UsageLedger>,
    sink: Arc<dyn UsageSink>,
    settings: FlushSettings,
    owed: Mutex<Owed>,
    /// Chunks whose answer was lost and could not be settled yet; settled at the start of the next flush. While one is
    /// open its flag set sends nothing (Go `settleEarlier` blocks that flag set only).
    parked: Mutex<Vec<Parked>>,
    stats: Arc<FlushStats>,
    read_only: AtomicBool,
    /// A batch has been written, and the log said so.
    delivered: AtomicBool,
    /// True while more records are owed than are kept: the warning is told once for each such episode.
    over_bound: AtomicBool,
    /// Uses taken from the ledger by the flush that runs and not yet settled, kept, parked or dropped. A flush cut off
    /// by the drain window leaves here what it had not finished, so [`Flusher::owed_count`] still tells of it.
    in_flight: AtomicI64,
    /// The records of the flush that runs that are neither settled nor kept yet, for `/info`.
    in_flight_records: AtomicU64,
    last_failed: AtomicBool,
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
        Self {
            name: name.to_owned(),
            ledger,
            sink,
            settings,
            owed: Mutex::new(Owed::new()),
            parked: Mutex::new(Vec::new()),
            stats: Arc::new(FlushStats::default()),
            read_only: AtomicBool::new(false),
            delivered: AtomicBool::new(false),
            over_bound: AtomicBool::new(false),
            in_flight: AtomicI64::new(0),
            in_flight_records: AtomicU64::new(0),
            last_failed: AtomicBool::new(false),
            panicked: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            tracer: OnceLock::new(),
        }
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
        self.stats.lost.fetch_add(total, Ordering::Relaxed);
        self.panicked.store(true, Ordering::Relaxed);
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
        let owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        let parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        owed.iter()
            .chain(parked.iter().flat_map(|p| p.records.iter()))
            .map(|r| r.count)
            .fold(self.in_flight.load(Ordering::Relaxed), i64::saturating_add)
    }

    /// The state of the exporter, as of now.
    #[must_use]
    pub fn state(&self) -> ExporterState {
        // both held: a record moves from the flush to one of them under its lock, so it is seen once
        let owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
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
        ExporterState {
            name: self.name.clone(),
            kind: self.sink.kind(),
            last_error: match (
                self.panicked.load(Ordering::Relaxed),
                self.last_failed.load(Ordering::Relaxed),
                read_only,
            ) {
                (true, ..) => "panic",
                (false, false, _) => "none",
                (false, true, true) => "readOnly",
                (false, true, false) => "other",
            },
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
    pub async fn run(&self, waiter: &dyn Waiter, mut stop: watch::Receiver<bool>) {
        let _ledger = KeepLedger(self);
        // a stop is a state: one asked before this run, seen or not, goes straight to the last flush
        while !*stop.borrow() {
            tokio::select! {
                () = waiter.wait(self.settings.interval) => { self.flush(waiter).await; }
                _ = stop.changed() => break,
            }
        }
        let _ = tokio::time::timeout(self.settings.drain_timeout, self.flush(waiter)).await;
    }

    /// The most records that stay owed.
    fn bound(&self) -> usize {
        let default = self.settings.max_in_memory.saturating_mul(QUEUED_FACTOR);
        self.settings
            .max_queued
            .unwrap_or_else(|| default.max(MIN_QUEUED))
    }

    /// Drop the oldest of `owed` over the bound and count them (Go drops the oldest events of the queue). Every path
    /// into `owed` ends here: a flush that panics every time never reaches the next [`Flusher::take_owed`].
    fn trim(&self, owed: &mut Owed) {
        let bound = self.bound();
        if owed.len() <= bound {
            return;
        }
        owed.sort_by_key(|r| r.last_used);
        let excess = owed.len().saturating_sub(bound);
        let dropped = owed
            .drain(..excess)
            .map(|r| r.count)
            .fold(0_i64, i64::saturating_add);
        self.stats.dropped.fetch_add(dropped, Ordering::Relaxed);
        if !self.over_bound.swap(true, Ordering::Relaxed) {
            tracing::warn!(exporter = %self.name, bound, "usage counts dropped: more records are owed than the queue holds; the oldest go first");
        }
    }

    /// The owed counts and the drain of the ledger, within the bound, in hand from here on: a panic before they are
    /// sent finds them in the in-flight totals.
    fn take_owed(&self) -> Vec<UsageRecord> {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        owed.extend(self.ledger.drain());
        self.trim(&mut owed);
        // re-armed only when the owed records are strictly under the bound: an episode that ends at exactly the bound
        // and goes over again is the same episode
        if owed.len() < self.bound() {
            self.over_bound.store(false, Ordering::Relaxed);
        }
        // under the lock: `state` sees each record either owed or in flight
        self.in_flight_records.store(
            u64::try_from(owed.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.in_flight.store(
            owed.iter().map(|r| r.count).fold(0, i64::saturating_add),
            Ordering::Relaxed,
        );
        std::mem::take(&mut *owed)
    }

    fn keep(&self, records: &[UsageRecord]) {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        owed.extend_from_slice(records);
        self.trim(&mut owed);
        drop(owed);
    }

    /// Keep records of the flush that runs: they leave the in-flight count under the lock that makes them owed, so a
    /// concurrent [`Flusher::owed_count`] sees them once.
    fn hand_back(&self, records: &[UsageRecord]) {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        owed.extend_from_slice(records);
        self.release(records);
        self.trim(&mut owed);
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
    async fn settle_parked(&self) -> BTreeSet<String> {
        // a chunk leaves `parked` only with its answer: a flush cut while the store is asked still owes it
        let asked: Vec<(AttemptId, String)> = self
            .parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|chunk| (chunk.attempt, chunk.flag_set.clone()))
            .collect();
        let mut blocked = BTreeSet::new();
        for (attempt, flag_set) in asked {
            let settlement = self.sink.settle(attempt).await;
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

    fn unpark(&self, attempt: AttemptId) -> Option<Parked> {
        let mut parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        let at = parked.iter().position(|chunk| chunk.attempt == attempt)?;
        Some(parked.remove(at))
    }

    /// A parked chunk that was not applied is owed again. It moves under the lock of `owed`, taken first as in
    /// [`Flusher::state`], so that a concurrent reader sees its records once.
    fn owe_parked(&self, attempt: AttemptId) {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(chunk) = self.unpark(attempt) {
            owed.extend(chunk.records);
            self.trim(&mut owed);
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
        let failed = self
            .flush_once(waiter, &mut span)
            .instrument(trace::ids_span(link))
            .await;
        self.last_failed.store(failed, Ordering::Relaxed);
        self.panicked.store(false, Ordering::Relaxed);
        span.finish(failed);
    }

    /// Whether the flush failed: a store that cannot take more, a chunk parked, or counts dropped (Go `flushSpan.end`:
    /// a failed flush is an error status).
    async fn flush_once(&self, waiter: &dyn Waiter, span: &mut trace::BackgroundSpan) -> bool {
        self.stats.flushes.fetch_add(1, Ordering::Relaxed);
        let dropped_before = self.stats.dropped.load(Ordering::Relaxed);
        let mut blocked = self.settle_parked().await;
        // a flag set whose lost answer the store could not settle sends nothing now: the flush did not do its work, even
        // when no new count of that set is owed
        let mut failed = !blocked.is_empty();
        // the ledger is drained on every flush, whatever is parked
        let owed = self.take_owed();
        let event_count = i64::try_from(owed.len()).unwrap_or(i64::MAX);
        span.set_with("semaphore.exporter.events", || {
            trace::Attr::Int(event_count)
        });
        let chunks = cut(owed);
        let mut stopped_at = chunks.len();
        for (position, chunk) in chunks.iter().enumerate() {
            let flag_set = chunk.records.first().map(|r| r.flag_set.clone());
            if flag_set.as_ref().is_some_and(|set| blocked.contains(set)) {
                self.hand_back(&chunk.records);
                continue;
            }
            match self.send(&chunk.records, chunk.index, waiter).await {
                Sent::Done => self.release(&chunk.records),
                // the chunk is parked: its flag set sends nothing more in this flush, the others go on (Go `round`)
                Sent::Parked => {
                    failed = true;
                    blocked.extend(flag_set);
                }
                Sent::Stop => {
                    failed = true;
                    stopped_at = position.saturating_add(1);
                    break;
                }
            }
        }
        for rest in chunks.iter().skip(stopped_at) {
            self.hand_back(&rest.records);
        }
        self.in_flight.store(0, Ordering::Relaxed);
        self.in_flight_records.store(0, Ordering::Relaxed);
        failed || self.stats.dropped.load(Ordering::Relaxed) > dropped_before
    }

    /// The retries of a chunk are over: keep it owed (a chunk whose answer was lost is parked, never resent before the
    /// store is asked) or drop it, as `onExhausted` says. A parked chunk lets the flush go on with the other flag sets; any other keep stops it.
    fn give_up(&self, chunk: &[UsageRecord], total: i64, lost: Option<AttemptId>) -> Sent {
        match self.settings.retry.on_exhausted {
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
                self.hand_back(chunk);
                Sent::Stop
            }
            OnExhausted::Drop => {
                if let Some(attempt) = lost {
                    // the counts are given up: the sink forgets the attempt
                    self.sink.abandon(attempt);
                    self.stats.lost.fetch_add(total, Ordering::Relaxed);
                }
                self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                Sent::Done
            }
        }
    }

    /// Send one chunk with the retry. Says whether the flush goes on (`Done`), goes on without this flag set (`Parked`) or stops (`Stop`: the chunk and the rest stay owed).
    ///
    /// A chunk whose answer was lost is never sent again before the store is asked whether it was applied
    /// ([`UsageSink::settle`], Go `resolve`).
    async fn send(&self, chunk: &[UsageRecord], index: usize, waiter: &dyn Waiter) -> Sent {
        let retry = self.settings.retry;
        let total: i64 = chunk.iter().map(|r| r.count).fold(0, i64::saturating_add);
        let mut backoff = retry.initial_backoff;
        let mut slept = Duration::ZERO;
        let mut attempt: u32 = 1;
        let mut lost: Option<AttemptId> = None;
        loop {
            let mut failed = UsageError::Unavailable;
            if let Some(id) = lost {
                match self.sink.settle(id).await {
                    Settlement::Applied => {
                        self.accepted(chunk);
                        return Sent::Done;
                    }
                    Settlement::Expired => {
                        self.unconfirmed(chunk);
                        return Sent::Done;
                    }
                    Settlement::NotApplied => lost = None,
                    Settlement::Unknown => failed = UsageError::Lost(id),
                }
            }
            if lost.is_none() {
                match self.sink.export(chunk, index).await {
                    Ok(()) => {
                        self.accepted(chunk);
                        return Sent::Done;
                    }
                    Err(err) => failed = err,
                }
            }
            match failed {
                UsageError::ReadOnly => {
                    self.stats.read_only.fetch_add(1, Ordering::Relaxed);
                    if !self.read_only.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            exporter = %self.name,
                            "the usage exporter's connection points at a read-only endpoint (a replica): nothing is written; point the exporter's connection at a writable endpoint; counts stay owed until then"
                        );
                    }
                    self.hand_back(chunk);
                    return Sent::Stop;
                }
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
                    let spent = attempt >= retry.max_attempts
                        || slept.saturating_add(backoff) > retry.max_elapsed;
                    if !spent {
                        waiter.wait(backoff).await;
                        slept = slept.saturating_add(backoff);
                        backoff = backoff.saturating_mul(2).min(retry.max_backoff);
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    tracing::warn!(exporter = %self.name, attempts = attempt, "the usage store is unavailable: retries are over");
                    return self.give_up(chunk, total, lost);
                }
            }
        }
    }
}
