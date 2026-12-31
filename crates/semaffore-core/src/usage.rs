//! Usage counting: the port [`UsageSink`] and the [`UsageLedger`] the request path counts into.
//!
//! Mirrors semaphore `internal/relay/service/usage/ledger.go`: the counters of a flag set are made when it is
//! published ([`UsageLedger::retain`]) and held by it, a request adds to them with no lock and no allocation (one add
//! for an answer that holds the whole flag set), a drain hands every flag that was used since the last drain over as
//! one [`UsageRecord`] and starts its counter again from zero. Counters are keyed by flag set name and flag key, not by
//! a flag set generation, so a count survives a reload of the flag files. The counter of a flag that no flag set holds
//! any more is exported and then dropped. Nothing is kept on disk and nothing is shared between replicas: the sink adds
//! the records up.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
#[non_exhaustive]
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

#[derive(Debug, Default)]
struct Slot {
    count: AtomicI64,
    last: AtomicI64,
}

impl Slot {
    fn add(&self, by: i64, now: i64) {
        self.last.fetch_max(now, Ordering::Relaxed);
        // `Release`, with the `Acquire` of the drain: the drain that takes this count also sees its time
        self.count.fetch_add(by, Ordering::Release);
    }
}

/// The counters of the flags of one flag set, made by [`UsageLedger::retain`] (semaphore `usage.Set`).
///
/// Immutable but for its counts: many requests read it at once, and none of them takes a lock. The flags are released by the first
/// drain after the last holder outside the ledger has dropped it, so no count can arrive after the release.
#[derive(Debug)]
pub struct SetCounters {
    flag_set: String,
    // keyed by the flag names of the configuration and only searched with the names of a request, so no caller can
    // fill it with colliding keys: the faster hasher is safe here
    index: HashMap<String, Arc<Slot>, foldhash::fast::RandomState>,
    /// The answers that held every flag of the set: a drain adds them to the counter of each flag, so that counting a
    /// whole flag set does not depend on its size.
    all: AtomicI64,
    all_last: AtomicI64,
    /// The latest `all_last` a fold took; only a fold, under the ledger's lock, touches it (see [`latest`]).
    all_taken: AtomicI64,
}

impl SetCounters {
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
    ///
    /// use semaffore_core::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let counters = ledger.retain("default", ["a", "b"].into_iter());
    /// counters.count_list(&BTreeSet::from(["a".to_owned(), "other".to_owned()]), 1_700_000_000);
    /// assert_eq!(ledger.drain_at(i64::MAX).len(), 1);
    /// counters.count_list(&BTreeSet::new(), 1_700_000_001);
    /// assert_eq!(ledger.drain_at(i64::MAX).len(), 2);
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

    /// Add the count of the whole answers to every flag, and start that count again.
    fn fold(&self) {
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

/// The counter of one flag as the ledger keeps it.
#[derive(Debug, Default)]
struct Held {
    slot: Arc<Slot>,
    /// Number of live [`SetCounters`] that hold the slot.
    refs: usize,
    /// Set by a drain that found the slot unused and unheld.
    idle: bool,
    /// The latest last use a drain took from the slot.
    taken: i64,
}

/// What the publishers of flag sets and the drain share; no request touches it.
#[derive(Debug, Default)]
struct Book {
    slots: BTreeMap<String, BTreeMap<String, Held>>,
    sets: Vec<Arc<SetCounters>>,
}

impl Book {
    /// Fold every set, and give back the flags of the sets that nothing but the ledger holds.
    fn fold_sets(&mut self) {
        self.release_unheld();
        for set in &self.sets {
            set.fold();
        }
    }

    /// Fold the sets that nothing but the ledger holds, give their flags back and forget them.
    fn release_unheld(&mut self) {
        let slots = &mut self.slots;
        self.sets.retain_mut(|set| {
            // unique: every holder has dropped it, and `get_mut` makes their last counts visible here
            if Arc::get_mut(set).is_none() {
                return true;
            }
            set.fold();
            if let Some(flags) = slots.get_mut(&set.flag_set) {
                for flag in set.index.keys() {
                    if let Some(held) = flags.get_mut(flag) {
                        held.refs = held.refs.saturating_sub(1);
                    }
                }
            }
            false
        });
    }
}

/// The counters of the flags of the relay.
///
/// # Examples
///
/// ```
/// use semaffore_core::{UsageLedger, UsageRecord};
///
/// let ledger = UsageLedger::new();
/// let counters = ledger.retain("default", std::iter::once("feature-a"));
/// counters.count("feature-a", 1_700_000_000);
/// counters.count_all(1_700_000_005);
/// assert_eq!(
///     ledger.drain_at(i64::MAX),
///     vec![UsageRecord {
///         flag_set: "default".to_owned(),
///         flag: "feature-a".to_owned(),
///         count: 2,
///         last_used: 1_700_000_005,
///     }]
/// );
/// assert!(ledger.drain_at(i64::MAX).is_empty());
/// ```
#[derive(Debug, Default)]
pub struct UsageLedger {
    book: Mutex<Book>,
    registrations: AtomicU64,
}

impl UsageLedger {
    /// An empty ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The counters of the named flags of a flag set (semaphore `Retain`): called when a flag set is published, never
    /// by a request. The counter of a flag that an earlier generation held is the same one.
    #[must_use]
    pub fn retain<'a>(
        &self,
        flag_set: &str,
        flags: impl Iterator<Item = &'a str>,
    ) -> Arc<SetCounters> {
        let mut book = self.book();
        let held_flags = book.slots.entry(flag_set.to_owned()).or_default();
        let mut index = HashMap::with_capacity_and_hasher(
            flags.size_hint().0,
            foldhash::fast::RandomState::default(),
        );
        for flag in flags {
            index.entry(flag.to_owned()).or_insert_with(|| {
                let held = held_flags.entry(flag.to_owned()).or_default();
                held.refs = held.refs.saturating_add(1);
                held.idle = false;
                Arc::clone(&held.slot)
            });
        }
        let set = Arc::new(SetCounters {
            flag_set: flag_set.to_owned(),
            index,
            all: AtomicI64::new(0),
            all_last: AtomicI64::new(0),
            all_taken: AtomicI64::new(0),
        });
        // here and not only in a drain, so that reloads do not pile up sets while nothing drains
        book.release_unheld();
        book.sets.push(Arc::clone(&set));
        drop(book);
        self.registrations.fetch_add(1, Ordering::Relaxed);
        set
    }

    /// Number of flags the ledger keeps a counter for: the flags of the live flag sets, and the removed ones that are
    /// not dropped yet (semaphore `Stats.Flags`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let held = ledger.retain("default", ["a", "b"].into_iter());
    /// assert_eq!(ledger.counters(), 2);
    /// # drop(held);
    /// ```
    #[must_use]
    pub fn counters(&self) -> usize {
        self.book().slots.values().map(BTreeMap::len).sum()
    }

    /// Number of counter sets the ledger holds: those of the published flag sets, and the dropped ones that the next
    /// [`Self::retain`] or [`Self::drain_at`] folds.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let held = ledger.retain("default", std::iter::once("feature-a"));
    /// assert_eq!(ledger.sets(), 1);
    /// # drop(held);
    /// ```
    #[must_use]
    pub fn sets(&self) -> usize {
        self.book().sets.len()
    }

    /// Number of times the counters of a flag set were made ([`Self::retain`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// assert_eq!(ledger.registrations(), 0);
    /// let held = ledger.retain("default", std::iter::once("a"));
    /// assert_eq!(ledger.registrations(), 1);
    /// # drop(held);
    /// ```
    #[must_use]
    pub fn registrations(&self) -> u64 {
        self.registrations.load(Ordering::Relaxed)
    }

    /// Hand over every flag used since the last drain, in flag set then flag order, and start the counters and their
    /// last uses again. A flag that no flag set holds keeps its counter for one whole drain without use, then it is
    /// dropped (semaphore `retire`).
    ///
    /// `now` (Unix seconds) is the time of this drain: no last use is later than it, so a request dated by a clock that
    /// was ahead does not date the uses after it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let counters = ledger.retain("default", std::iter::once("a"));
    /// counters.count("a", 90_000);
    /// assert_eq!(ledger.drain_at(1_000)[0].last_used, 1_000);
    /// counters.count("a", 1_060);
    /// assert_eq!(ledger.drain_at(1_100)[0].last_used, 1_060);
    /// ```
    #[must_use]
    pub fn drain_at(&self, now: i64) -> Vec<UsageRecord> {
        let mut book = self.book();
        book.fold_sets();
        let mut out = Vec::new();
        book.slots.retain(|flag_set, flags| {
            flags.retain(|flag, held| {
                let count = held.slot.count.swap(0, Ordering::Acquire);
                held.taken = latest(&held.slot.last, held.taken);
                if count > 0 {
                    held.idle = false;
                    out.push(UsageRecord {
                        flag_set: flag_set.clone(),
                        flag: flag.clone(),
                        count,
                        last_used: held.taken.min(now),
                    });
                    return true;
                }
                let gone = held.refs == 0 && held.idle;
                held.idle = held.refs == 0;
                !gone
            });
            !flags.is_empty()
        });
        drop(book);
        out
    }
}
