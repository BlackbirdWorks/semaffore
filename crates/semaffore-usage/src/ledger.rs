//! The ledger of the usage counts: what holds the counters of the published flag sets and drains them for the flusher.
//!
//! Mirrors semaphore `internal/relay/service/usage/ledger.go`: the counters of a flag set are made when it is
//! published ([`UsageLedger::retain`]) and held by it, a drain hands every flag that was used since the last drain over
//! as one [`UsageRecord`] and starts its counter again from zero. Counters are keyed by flag set name and flag key, not
//! by a flag set generation, so a count survives a reload of the flag files. The counter of a flag that no flag set
//! holds any more is exported and then dropped. Nothing is kept on disk and nothing is shared between replicas: the sink
//! adds the records up.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use semaffore_core::{RetainCounters, SetCounters, UsageRecord, UsageSlot};

/// The counter of one flag as the ledger keeps it.
#[derive(Debug, Default)]
struct Held {
    slot: Arc<UsageSlot>,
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
    /// The flag keys are the ones that the published [`SetCounters`] hold.
    slots: BTreeMap<String, BTreeMap<Arc<str>, Held>>,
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
            if let Some(flags) = slots.get_mut(set.flag_set()) {
                for flag in set.flags() {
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
/// use semaffore_core::UsageRecord;
/// use semaffore_usage::UsageLedger;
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

    /// The counters of the named flags of a flag set (semaphore `Retain`): called when a flag set is published, never
    /// by a request. The counter of a flag that an earlier generation held is the same one.
    #[must_use]
    pub fn retain<'a>(
        &self,
        flag_set: &str,
        flags: impl Iterator<Item = &'a str>,
    ) -> Arc<SetCounters> {
        let mut book = self.book.lock();
        let held_flags = book.slots.entry(flag_set.to_owned()).or_default();
        let set = Arc::new(SetCounters::sharing_keys(flag_set, flags, |flag| {
            let key = held_flags
                .get_key_value(flag)
                .map_or_else(|| Arc::from(flag), |(key, _)| Arc::clone(key));
            let held = held_flags.entry(Arc::clone(&key)).or_default();
            held.refs = held.refs.saturating_add(1);
            held.idle = false;
            (key, Arc::clone(&held.slot))
        }));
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
    /// use semaffore_usage::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let held = ledger.retain("default", ["a", "b"].into_iter());
    /// assert_eq!(ledger.counters(), 2);
    /// # drop(held);
    /// ```
    #[must_use]
    pub fn counters(&self) -> usize {
        self.book.lock().slots.values().map(BTreeMap::len).sum()
    }

    /// Number of counter sets the ledger holds: those of the published flag sets, and the dropped ones that the next
    /// [`Self::retain`] or [`Self::drain_at`] folds.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_usage::UsageLedger;
    ///
    /// let ledger = UsageLedger::new();
    /// let held = ledger.retain("default", std::iter::once("feature-a"));
    /// assert_eq!(ledger.sets(), 1);
    /// # drop(held);
    /// ```
    #[must_use]
    pub fn sets(&self) -> usize {
        self.book.lock().sets.len()
    }

    /// Number of times the counters of a flag set were made ([`Self::retain`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_usage::UsageLedger;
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
    /// use semaffore_usage::UsageLedger;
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
        let mut book = self.book.lock();
        book.fold_sets();
        let mut out = Vec::new();
        book.slots.retain(|flag_set, flags| {
            flags.retain(|flag, held| {
                let (count, taken) = held.slot.take(held.taken);
                held.taken = taken;
                if count > 0 {
                    held.idle = false;
                    out.push(UsageRecord {
                        flag_set: flag_set.clone(),
                        flag: flag.to_string(),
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

impl RetainCounters for UsageLedger {
    fn retain(&self, flag_set: &str, flags: &mut dyn Iterator<Item = &str>) -> Arc<SetCounters> {
        Self::retain(self, flag_set, flags)
    }
}
