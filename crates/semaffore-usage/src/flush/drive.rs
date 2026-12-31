//! The task of a [`Flusher`] and its flushes.

use super::{
    Chunk, EARLY_PAUSE, Fanout, FlushSettings, FlushStats, Flusher, KeepLedger, Parked, Pass,
    Queue, Sent, cut, flag_set_of, go_first, share,
};
use semaffore_core::AttemptId;
use semaffore_core::Component;
use semaffore_core::ExporterState;
use semaffore_core::Settlement;
use semaffore_core::SharedTracer;
use semaffore_core::UsageRecord;
use semaffore_core::UsageSink;
use semaffore_core::Waiter;
use semaffore_eval::Clock;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::Instrument;

impl Flusher {
    /// A flusher of the same ledger as this one, for one more exporter: from now on every drain of the ledger goes to
    /// both.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_usage::{FlushSettings, Flusher, UsageLedger};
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

    pub(super) fn joined(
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

    pub(super) fn failed_now(&self) {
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
    /// use semaffore_usage::{FlushSettings, Flusher, UsageLedger};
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
    /// use semaffore_usage::{FlushSettings, Flusher, RetrySettings};
    /// use semaffore_core::{UsageError, UsageRecord, UsageSink};
    /// use semaffore_usage::UsageLedger;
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
    pub(super) async fn flush_early(&self, waiter: &dyn Waiter) {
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
    pub(super) fn early_pause_after(&self, failures: u32) -> Duration {
        let doubled = EARLY_PAUSE.saturating_mul(2_u32.saturating_pow(failures.saturating_sub(1)));
        doubled.min(self.settings.retry.max_backoff.max(EARLY_PAUSE))
    }

    /// The owed counts and, with `drain`, those of the ledger, within the bound, in hand from here on: a panic before
    /// they are sent finds them in the in-flight totals.
    pub(super) fn take_owed(&self, drain: bool) -> Vec<UsageRecord> {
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
    pub(super) fn hand_back<'a>(&self, chunks: impl IntoIterator<Item = &'a [UsageRecord]>) {
        let mut owed = self.queue.owed();
        for records in chunks {
            owed.extend(records.iter().cloned());
            self.release(records);
        }
        // once, however many chunks: a trim sorts all that is owed
        self.queue.trim(&mut owed);
        drop(owed);
    }

    pub(super) fn release(&self, records: &[UsageRecord]) {
        let total = records.iter().map(|r| r.count).fold(0, i64::saturating_add);
        self.in_flight.fetch_sub(total, Ordering::Relaxed);
        let count = u64::try_from(records.len()).unwrap_or(u64::MAX);
        self.in_flight_records.fetch_sub(count, Ordering::Relaxed);
    }

    /// The chunks whose answer was lost in an earlier flush: ask the store before anything of their flag set is sent.
    /// Returns the flag sets that still cannot be settled: those send nothing in this flush, the others do.
    pub(super) async fn settle_parked(&self, pass: &mut Pass) -> BTreeSet<String> {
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
    pub(super) async fn settle(
        &self,
        attempt: AttemptId,
        until: Instant,
        pass: &mut Pass,
    ) -> Settlement {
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

    pub(super) fn unpark(&self, attempt: AttemptId) -> Option<Parked> {
        let mut parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        let at = parked.iter().position(|chunk| chunk.attempt == attempt)?;
        Some(parked.remove(at))
    }

    /// A parked chunk that was not applied is owed again. It moves under the lock of `owed`, taken first as in
    /// [`Flusher::state`], so that a concurrent reader sees its records once.
    pub(super) fn owe_parked(&self, attempt: AttemptId) {
        let mut owed = self.queue.owed();
        if let Some(chunk) = self.unpark(attempt) {
            owed.extend(chunk.records);
            self.queue.trim(&mut owed);
        }
        drop(owed);
    }

    pub(super) fn accepted(&self, records: &[UsageRecord]) {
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
    pub(super) fn unconfirmed(&self, records: &[UsageRecord]) {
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
    pub(super) async fn flush_within(
        &self,
        waiter: &dyn Waiter,
        bound: Duration,
        drain: bool,
    ) -> bool {
        let mut span = semaffore_core::BackgroundSpan::start(
            self.tracer.get(),
            Component::Exporter,
            "flush",
            "flush failed",
        );
        if span.is_recording() {
            span.set(
                "semaphore.exporter.name",
                semaffore_core::Attr::Str(self.name.clone()),
            );
            span.set(
                "semaphore.exporter.kind",
                semaffore_core::Attr::Str(self.sink.kind().to_owned()),
            );
            span.set("semaphore.exporter.events", semaffore_core::Attr::Int(0));
        }
        // the lines of this flush carry the IDs of its span
        let link = span.trace().link();
        let (failed, unreached) = self
            .flush_once(waiter, (bound, drain), &mut span)
            .instrument(semaffore_core::ids_span(link))
            .await;
        span.finish(failed);
        unreached
    }

    /// Whether the flush failed: a store that cannot take more, a chunk parked, or counts dropped (Go `flushSpan.end`:
    /// a failed flush is an error status), and whether it did not send all it was to send.
    pub(super) async fn flush_once(
        &self,
        waiter: &dyn Waiter,
        (bound, drain): (Duration, bool),
        span: &mut semaffore_core::BackgroundSpan,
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
            semaffore_core::Attr::Int(event_count)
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
    pub(super) fn slow_last(&self, chunks: &mut [Chunk]) {
        let slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        chunks.sort_by_key(|chunk| flag_set_of(chunk).is_some_and(|set| slow.contains(set)));
    }

    /// Go `markSlow`, `settleSlow`: slow from a write that used a whole flush and was not done, until one is done.
    /// A set that was cut after writes of this flush keeps its turn.
    pub(super) fn judge_slow(&self, flag_set: Option<&str>, done: bool, alone: bool, pass: &Pass) {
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
    pub(super) async fn send_all(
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
}
