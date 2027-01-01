//! Usage counting: the counters the request path counts into, and the ports of the usage side.
//!
//! [`RetainCounters`] makes the [`SetCounters`] of a flag set when it is published; a request adds to them with no lock
//! and no allocation (one add for an answer that holds the whole flag set). [`UsageSink`] is where the counts go, and
//! [`ExporterStatus`] is what `/info` and the metrics ask of the task that sends them.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use jiff::Timestamp;
use thiserror::Error;

use crate::source::BoxFuture;

/// The use of one flag of one flag set since the last drain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageRecord {
    /// Name of the flag set.
    pub flag_set: String,
    /// Key of the flag.
    pub flag: String,
    /// Answers that held the flag.
    pub count: i64,
    /// The latest answer, in Unix seconds (UTC).
    pub last_used: i64,
}

/// One transaction whose answer was lost, as the sink names it (semaphore `kvusage` `attempt`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptId(pub u64);

/// Why a sink did not take a batch.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum UsageError {
    /// The endpoint refuses writes (a replica, for example a secondary of a global datastore): a fault of the
    /// configuration that a retry does not cure.
    #[error("the usage store is read-only")]
    ReadOnly,
    /// The store could not be reached or did not answer, and nothing was applied (or the sink cannot tell: it wrote
    /// no marker). The batch is sent again.
    #[error("the usage store is unavailable")]
    Unavailable,
    /// The store refused the batch for good.
    #[error("the usage store refused the batch")]
    Refused,
    /// The transaction was applied, but the store refused some of its commands for good: this many uses are lost
    /// (semaphore `judgeCommitted`, `lostUses`). The rest of the batch is written and is not sent again.
    #[error("the usage store applied the batch but refused some of its counts")]
    PartlyRefused(i64),
    /// No answer came and the transaction may have been applied: ask [`UsageSink::settle`] before any resend.
    #[error("the usage store did not answer; the batch may be applied")]
    Lost(AttemptId),
}

/// What the store says about a transaction whose answer was lost (semaphore `kvusage` `resolve`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    /// The delivery marker holds the id of the attempt: the transaction was applied. It is not sent again.
    Applied,
    /// The marker is not there: the transaction was not applied. It is sent again.
    NotApplied,
    /// The marker is not there and is older than its safe age: it may have expired, so nobody can tell. The counts
    /// are not sent again and are counted as dropped (`settleEarlier`: a double count is worse than a counted loss).
    Expired,
    /// The store could not be asked. The attempt stays open.
    Unknown,
}

/// Where usage records go (semaphore `exporter.Exporter` of `UsageEvent`s).
pub trait UsageSink: Send + Sync {
    /// Write one transaction: the records of one chunk, all of one flag set. `index` is the number of the chunk in its
    /// flag set (0 for the first 500 flags in key order), which keeps the delivery marker of each chunk apart.
    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>>;

    /// [`UsageSink::export`] inside the time of one flush: the flusher calls this one. A sink that waits for a store
    /// overrides it, stops waiting at `deadline` and answers [`UsageError::Lost`] when the write may have been applied.
    /// A write that runs on past the deadline is dropped by the flusher and sent again later, with no way to tell
    /// whether it was applied.
    fn export_by<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let _ = deadline;
        self.export(records, index)
    }

    /// Ask the store whether the transaction of a lost answer was applied, and close that attempt. A sink that never
    /// answers [`UsageError::Lost`] needs nothing here.
    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        let _ = attempt;
        Box::pin(async { Settlement::NotApplied })
    }

    /// Forget the attempt of a lost answer that will never be settled (the counts were dropped by `onExhausted: drop`).
    fn abandon(&self, attempt: AttemptId) {
        let _ = attempt;
    }

    /// Wait for what the sink still writes beside its flushes. Only the flush at shutdown calls this, inside
    /// `drainTimeout`: a sink that starts such a write overrides it, as the process may end right after.
    fn finish(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    /// Exporter kind for telemetry (`semaphore.exporter.kind`, Go `bootstrap.ExporterValkey`).
    fn kind(&self) -> &'static str;

    /// Writes whose answer was lost and that are not yet settled or given up. A sink that does not tell says zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::UsageSink;
    /// use semaffore_testhelpers::MemoryUsageSink;
    ///
    /// assert_eq!(MemoryUsageSink::default().open_attempts(), 0);
    /// ```
    fn open_attempts(&self) -> usize {
        0
    }
}

/// What makes the counters of the published flag sets (semaphore `usage.Ledger`). The registry calls it at a
/// publication, never for a request.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use parking_lot::Mutex;
/// use std::sync::Arc;
///
/// use semaffore_core::{RetainCounters, SetCounters, UsageSlot};
///
/// /// Keeps one slot for each flag of each flag set, so a flag that stays across a reload keeps its counts.
/// #[derive(Debug, Default)]
/// struct Kept(Mutex<BTreeMap<(String, String), Arc<UsageSlot>>>);
///
/// impl RetainCounters for Kept {
///     fn retain(&self, set: &str, flags: &mut dyn Iterator<Item = &str>) -> Arc<SetCounters> {
///         let mut kept = self.0.lock();
///         Arc::new(SetCounters::new(set, flags, |flag| {
///             Arc::clone(kept.entry((set.to_owned(), flag.to_owned())).or_default())
///         }))
///     }
/// }
///
/// let kept = Kept::default();
/// let before = kept.retain("default", &mut ["a", "b"].into_iter());
/// before.count("a", 1_700_000_000);
/// // a reload: `a` stays, `b` is gone, `c` is new
/// let after = kept.retain("default", &mut ["a", "c"].into_iter());
/// after.count("a", 1_700_000_001);
/// let key = ("default".to_owned(), "a".to_owned());
/// let slot = Arc::clone(&kept.0.lock()[&key]);
/// assert_eq!(slot.take(0), (2, 1_700_000_001));
/// ```
pub trait RetainCounters: std::fmt::Debug + Send + Sync {
    /// The counters of the named flags of a flag set; the counter of a flag that an earlier generation held is the
    /// same one.
    #[must_use]
    fn retain(&self, flag_set: &str, flags: &mut dyn Iterator<Item = &str>) -> Arc<SetCounters>;
}

/// The counts of an exporter that only go up.
///
/// # Examples
///
/// ```
/// use semaffore_core::ExporterCounts;
///
/// let counts = ExporterCounts { flushes: 1, ..ExporterCounts::default() };
/// assert_eq!((counts.flushes, counts.written), (1, 0));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExporterCounts {
    /// Flushes made.
    pub flushes: u64,
    /// Chunks the sink took.
    pub chunks: u64,
    /// Uses the sink took.
    pub written: i64,
    /// Flushes the endpoint refused as read-only.
    pub read_only: u64,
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

/// What `/info` and the metrics ask of an exporter.
///
/// # Examples
///
/// ```
/// use semaffore_core::{ExporterCounts, ExporterState, ExporterStatus};
///
/// /// An exporter that has not flushed yet.
/// #[derive(Debug)]
/// struct Idle;
///
/// impl ExporterStatus for Idle {
///     fn state(&self) -> ExporterState {
///         ExporterState {
///             name: "idle".to_owned(),
///             kind: "none",
///             last_error: "none",
///             last_error_at: None,
///             flush_failures: 0,
///             queued: 0,
///             usage_lost: 0,
///             usage_dropped: 0,
///             read_only: false,
///             state: "stopped",
///         }
///     }
///
///     fn counts(&self) -> ExporterCounts {
///         ExporterCounts::default()
///     }
///
///     fn open_attempts(&self) -> usize {
///         0
///     }
/// }
///
/// assert_eq!((Idle.state().name.as_str(), Idle.open_attempts()), ("idle", 0));
/// ```
pub trait ExporterStatus: std::fmt::Debug + Send + Sync {
    /// The exporter as of now.
    #[must_use]
    fn state(&self) -> ExporterState;
    /// Its counts as of now.
    #[must_use]
    fn counts(&self) -> ExporterCounts;
    /// Writes whose answer was lost and that are not yet settled or given up.
    #[must_use]
    fn open_attempts(&self) -> usize;
}

/// The counter of one flag: the flag sets that hold the flag and the [`RetainCounters`] that made them share it.
///
/// # Examples
///
/// ```
/// use semaffore_core::UsageSlot;
///
/// assert_eq!(UsageSlot::default().take(7), (0, 7));
/// ```
#[derive(Debug, Default)]
pub struct UsageSlot {
    count: AtomicI64,
    last: AtomicI64,
}

impl UsageSlot {
    /// Take the uses counted since the last take, and the latest use of them; `before` is the latest use that the
    /// take before this one gave. The count starts again from zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{SetCounters, UsageSlot};
    ///
    /// let slot = Arc::new(UsageSlot::default());
    /// let counters = SetCounters::new("default", ["a"].into_iter(), |_| Arc::clone(&slot));
    /// counters.count("a", 1_700_000_000);
    /// assert_eq!(slot.take(0), (1, 1_700_000_000));
    /// assert_eq!(slot.take(1_700_000_000), (0, 1_700_000_000));
    /// ```
    #[must_use]
    pub fn take(&self, before: i64) -> (i64, i64) {
        let count = self.count.swap(0, Ordering::Acquire);
        (count, latest(&self.last, before))
    }

    fn add(&self, by: i64, now: i64) {
        self.last.fetch_max(now, Ordering::Relaxed);
        // `Release`, with the `Acquire` of the drain: the drain that takes this count also sees its time
        self.count.fetch_add(by, Ordering::Release);
    }
}

/// The counters of the flags of one flag set, made by [`RetainCounters::retain`] (semaphore `usage.Set`).
///
/// Immutable but for its counts: many requests read it at once, and none of them takes a lock. The flags are released by the first
/// drain after the last holder outside the ledger of them has dropped it, so no count can arrive after the release.
#[derive(Debug)]
pub struct SetCounters {
    flag_set: String,
    // keyed by the flag names of the configuration and only searched with the names of a request, so no caller can
    // fill it with colliding keys: the faster hasher is safe here
    index: HashMap<Arc<str>, Arc<UsageSlot>, foldhash::fast::RandomState>,
    /// The answers that held every flag of the set: a drain adds them to the counter of each flag, so that counting a
    /// whole flag set does not depend on its size.
    all: AtomicI64,
    all_last: AtomicI64,
    /// The latest `all_last` a fold took; only a fold, under the ledger's lock, touches it (see [`latest`]).
    all_taken: AtomicI64,
}

impl SetCounters {
    /// The counters of the named flags of a flag set, each once; `slot` gives the counter of a flag.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SetCounters;
    ///
    /// let counters = SetCounters::new("default", ["a", "a", "b"].into_iter(), |_| Default::default());
    /// assert_eq!((counters.flag_set(), counters.flags().count()), ("default", 2));
    /// ```
    #[must_use]
    pub fn new<'a>(
        flag_set: &str,
        flags: impl Iterator<Item = &'a str>,
        mut slot: impl FnMut(&str) -> Arc<UsageSlot>,
    ) -> Self {
        Self::sharing_keys(flag_set, flags, |flag| (Arc::from(flag), slot(flag)))
    }

    /// [`SetCounters::new`] for a maker that holds the flag keys itself: `held` gives its copy of the key with the
    /// counter of the flag, and the set keeps that copy instead of one of its own.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::SetCounters;
    ///
    /// let key: Arc<str> = Arc::from("a");
    /// let counters = SetCounters::sharing_keys("default", ["a"].into_iter(), |_| {
    ///     (Arc::clone(&key), Default::default())
    /// });
    /// assert_eq!(counters.flags().next().map(str::as_ptr), Some(key.as_ptr()));
    /// ```
    #[must_use]
    pub fn sharing_keys<'a>(
        flag_set: &str,
        flags: impl Iterator<Item = &'a str>,
        mut held: impl FnMut(&str) -> (Arc<str>, Arc<UsageSlot>),
    ) -> Self {
        let mut index = HashMap::with_capacity_and_hasher(
            flags.size_hint().0,
            foldhash::fast::RandomState::default(),
        );
        for flag in flags {
            if !index.contains_key(flag) {
                let (key, slot) = held(flag);
                index.insert(key, slot);
            }
        }
        Self {
            flag_set: flag_set.to_owned(),
            index,
            all: AtomicI64::new(0),
            all_last: AtomicI64::new(0),
            all_taken: AtomicI64::new(0),
        }
    }

    /// The name of the flag set.
    #[must_use]
    pub fn flag_set(&self) -> &str {
        &self.flag_set
    }

    /// The flags that are counted, in no order.
    pub fn flags(&self) -> impl Iterator<Item = &str> {
        self.index.keys().map(AsRef::as_ref)
    }

    /// Count one answer at `now` (Unix seconds) that held the flag; a flag the set does not hold is not usage.
    pub fn count(&self, flag: &str, now: i64) {
        if let Some(slot) = self.index.get(flag) {
            slot.add(1, now);
        }
    }

    /// Count one answer that held the listed flags, each once; the names that are not flags of the set are left out.
    /// An empty list is the whole set: it is what a request that names no flag asks for.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeSet;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{SetCounters, UsageSlot};
    ///
    /// let (a, b) = (Arc::new(UsageSlot::default()), Arc::new(UsageSlot::default()));
    /// let counters = SetCounters::new("default", ["a", "b"].into_iter(), |flag| {
    ///     Arc::clone(if flag == "a" { &a } else { &b })
    /// });
    /// counters.count_list(&BTreeSet::from(["a".to_owned(), "other".to_owned()]), 1_700_000_000);
    /// assert_eq!((a.take(0).0, b.take(0).0), (1, 0));
    /// counters.count_list(&BTreeSet::new(), 1_700_000_001);
    /// counters.fold();
    /// assert_eq!((a.take(0).0, b.take(0).0), (1, 1));
    /// ```
    pub fn count_list(&self, flags: &BTreeSet<String>, now: i64) {
        if flags.is_empty() {
            self.count_all(now);
            return;
        }
        for flag in flags {
            self.count(flag, now);
        }
    }

    /// Count one answer that held every flag of the set: one add, whatever the number of flags.
    pub fn count_all(&self, now: i64) {
        self.all_last.fetch_max(now, Ordering::Relaxed);
        self.all.fetch_add(1, Ordering::Release);
    }

    /// Whether the set holds exactly these flags (distinct names): a generation with the same flags takes it over.
    pub(crate) fn holds_all<'a>(
        &self,
        size: usize,
        mut flags: impl Iterator<Item = &'a str>,
    ) -> bool {
        self.index.len() == size && flags.all(|flag| self.index.contains_key(flag))
    }

    /// Add the count of the whole answers to every flag, and start that count again. Only the usage ledger calls it,
    /// one call at a time: before a [`UsageSlot::take`] of one of these flags.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{SetCounters, UsageSlot};
    ///
    /// let slot = Arc::new(UsageSlot::default());
    /// let counters = SetCounters::new("default", ["a"].into_iter(), |_| Arc::clone(&slot));
    /// counters.count_all(1_700_000_000);
    /// assert_eq!(slot.take(0), (0, 0));
    /// counters.fold();
    /// assert_eq!(slot.take(0), (1, 1_700_000_000));
    /// ```
    pub fn fold(&self) {
        let whole = self.all.swap(0, Ordering::Acquire);
        if whole == 0 {
            return;
        }
        let last = latest(&self.all_last, self.all_taken.load(Ordering::Relaxed));
        self.all_taken.store(last, Ordering::Relaxed);
        for slot in self.index.values() {
            slot.add(whole, last);
        }
    }
}

/// The last use since the drain (or fold) before, which starts it again; `before` is what that one took.
///
/// Call it after the count was taken with `Acquire`. A request writes its time and then adds its count, so a count taken
/// with no time beside it is of a request whose time the drain before already took: `before` is that time or a later one.
fn latest(last: &AtomicI64, before: i64) -> i64 {
    match last.swap(0, Ordering::Relaxed) {
        0 => before,
        since => since,
    }
}
