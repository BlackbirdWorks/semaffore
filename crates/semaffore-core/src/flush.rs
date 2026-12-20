//! The usage flusher: on every tick it folds the ledger into the counts it owes, cuts them into chunks of
//! [`FLAGS_PER_CHUNK`] flags of one flag set and hands each chunk to the [`UsageSink`].
//!
//! Mirrors semaphore `exporter/kvusage`: `FlagsPerTransaction` (the cut), `judge.go` `readOnlyVerdict` and
//! `engine.go` `noteReadOnly` (a refusal with `READONLY` stops the flush, is told once, and the counts stay owed: they
//! wait until the endpoint accepts writes), the retry settings of the exporter entry (`retry`, `onExhausted`: keep or
//! drop) and the drain at shutdown (one last flush inside `drainTimeout`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;

use crate::poll::Waiter;
use crate::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};

/// Most flags of one flag set in one chunk, one `MULTI`/`EXEC` (Go `kvusage.FlagsPerTransaction`).
pub const FLAGS_PER_CHUNK: usize = 500;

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
    /// Most distinct flags kept owed; the newest over it are dropped and counted.
    pub max_in_memory: usize,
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

type Owed = BTreeMap<(String, String), (i64, i64)>;

/// Hands the counts of the ledger to a sink.
pub struct Flusher {
    name: String,
    ledger: Arc<UsageLedger>,
    sink: Arc<dyn UsageSink>,
    settings: FlushSettings,
    owed: Mutex<Owed>,
    stats: Arc<FlushStats>,
    read_only: AtomicBool,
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
            stats: Arc::new(FlushStats::default()),
            read_only: AtomicBool::new(false),
        }
    }

    /// The counters.
    #[must_use]
    pub fn stats(&self) -> Arc<FlushStats> {
        Arc::clone(&self.stats)
    }

    /// The uses that are owed: taken from the ledger and not yet written.
    #[must_use]
    pub fn owed_count(&self) -> i64 {
        let owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        owed.values()
            .map(|(count, _)| *count)
            .fold(0, i64::saturating_add)
    }

    /// Flush on every tick of `waiter` until `stop` turns true, then once more inside `drainTimeout`.
    pub async fn run(&self, waiter: &dyn Waiter, mut stop: watch::Receiver<bool>) {
        loop {
            tokio::select! {
                () = waiter.wait(self.settings.interval) => { self.flush(waiter).await; }
                _ = stop.changed() => break,
            }
            if *stop.borrow() {
                break;
            }
        }
        let _ = tokio::time::timeout(self.settings.drain_timeout, self.flush(waiter)).await;
    }

    fn take_owed(&self) -> Vec<UsageRecord> {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        for record in self.ledger.drain() {
            let entry = owed.entry((record.flag_set, record.flag)).or_insert((0, 0));
            entry.0 = entry.0.saturating_add(record.count);
            entry.1 = entry.1.max(record.last_used);
        }
        let mut dropped = 0_i64;
        while owed.len() > self.settings.max_in_memory {
            if let Some((_, (count, _))) = owed.pop_last() {
                dropped = dropped.saturating_add(count);
            }
        }
        if dropped > 0 {
            self.stats.dropped.fetch_add(dropped, Ordering::Relaxed);
            tracing::warn!(exporter = %self.name, "usage counts dropped: more flags are owed than maxEventInMemory");
        }
        std::mem::take(&mut *owed)
            .into_iter()
            .map(|((flag_set, flag), (count, last_used))| UsageRecord {
                flag_set,
                flag,
                count,
                last_used,
            })
            .collect()
    }

    fn keep(&self, records: &[UsageRecord]) {
        let mut owed = self.owed.lock().unwrap_or_else(PoisonError::into_inner);
        for record in records {
            let entry = owed
                .entry((record.flag_set.clone(), record.flag.clone()))
                .or_insert((0, 0));
            entry.0 = entry.0.saturating_add(record.count);
            entry.1 = entry.1.max(record.last_used);
        }
        drop(owed);
    }

    /// One flush: the counts owed and the ledger, in chunks of one flag set.
    pub async fn flush(&self, waiter: &dyn Waiter) {
        self.stats.flushes.fetch_add(1, Ordering::Relaxed);
        let records = self.take_owed();
        let mut chunks: Vec<&[UsageRecord]> = Vec::new();
        let mut start = 0;
        while start < records.len() {
            let set = records.get(start).map(|r| r.flag_set.as_str());
            let same = records
                .get(start..)
                .unwrap_or_default()
                .iter()
                .take(FLAGS_PER_CHUNK)
                .take_while(|r| Some(r.flag_set.as_str()) == set)
                .count()
                .max(1);
            let end = start.saturating_add(same).min(records.len());
            if let Some(chunk) = records.get(start..end) {
                chunks.push(chunk);
            }
            start = end;
        }
        let mut stopped_at = chunks.len();
        for (index, chunk) in chunks.iter().enumerate() {
            if !self.send(chunk, waiter).await {
                stopped_at = index.saturating_add(1);
                break;
            }
        }
        for rest in chunks.iter().skip(stopped_at) {
            self.keep(rest);
        }
    }

    /// Send one chunk with the retry. Returns false when the flush must stop (the chunk and the rest stay owed).
    async fn send(&self, chunk: &[UsageRecord], waiter: &dyn Waiter) -> bool {
        let retry = self.settings.retry;
        let total: i64 = chunk.iter().map(|r| r.count).fold(0, i64::saturating_add);
        let mut backoff = retry.initial_backoff;
        let mut slept = Duration::ZERO;
        let mut attempt: u32 = 1;
        loop {
            match self.sink.export(chunk).await {
                Ok(()) => {
                    self.stats.chunks.fetch_add(1, Ordering::Relaxed);
                    self.stats.written.fetch_add(total, Ordering::Relaxed);
                    if self.read_only.swap(false, Ordering::Relaxed) {
                        tracing::info!(exporter = %self.name, "the usage exporter's store accepts writes again");
                    }
                    return true;
                }
                Err(UsageError::ReadOnly) => {
                    self.stats.read_only.fetch_add(1, Ordering::Relaxed);
                    if !self.read_only.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            exporter = %self.name,
                            "the usage exporter's connection points at a read-only endpoint (a replica): nothing is written; point the exporter's connection at a writable endpoint; counts stay owed until then"
                        );
                    }
                    self.keep(chunk);
                    return false;
                }
                Err(UsageError::Refused) => {
                    self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                    tracing::warn!(exporter = %self.name, "the usage store refused a batch for good: its counts are dropped");
                    return true;
                }
                Err(UsageError::Unavailable) => {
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
                    match retry.on_exhausted {
                        OnExhausted::Keep => {
                            self.keep(chunk);
                            return false;
                        }
                        OnExhausted::Drop => {
                            self.stats.dropped.fetch_add(total, Ordering::Relaxed);
                            return true;
                        }
                    }
                }
            }
        }
    }
}
