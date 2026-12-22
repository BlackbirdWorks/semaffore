//! Usage counting: the port [`UsageSink`] and the [`UsageLedger`] the request path counts into.
//!
//! Mirrors semaphore `internal/relay/service/usage/ledger.go`: a request adds one to the counter of a flag (no lock,
//! no allocation once the flag is known), a drain hands every flag that was used since the last drain over as one
//! [`UsageRecord`] and starts its counter again from zero. Counters are keyed by flag set name and flag key, not by a
//! flag set generation, so a count survives a reload of the flag files (as the slots of the Go ledger are shared by
//! every generation). Nothing is kept on disk and nothing is shared between replicas: the sink adds the records up.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;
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

    /// Exporter kind for telemetry (`semaphore.exporter.kind`, Go `bootstrap.ExporterValkey`).
    fn kind(&self) -> &'static str {
        "valkey"
    }
}

#[derive(Debug, Default)]
struct Slot {
    count: AtomicI64,
    last: AtomicI64,
}

type Table = HashMap<String, HashMap<String, Arc<Slot>>>;

/// The counters of the flags of the relay.
///
/// # Examples
///
/// ```
/// use semaffore_core::usage::{UsageLedger, UsageRecord};
///
/// let ledger = UsageLedger::new();
/// ledger.count("default", "feature-a", 1_700_000_000);
/// ledger.count("default", "feature-a", 1_700_000_005);
/// assert_eq!(
///     ledger.drain(),
///     vec![UsageRecord {
///         flag_set: "default".to_owned(),
///         flag: "feature-a".to_owned(),
///         count: 2,
///         last_used: 1_700_000_005,
///     }]
/// );
/// assert!(ledger.drain().is_empty());
/// ```
#[derive(Debug, Default)]
pub struct UsageLedger {
    table: ArcSwap<Table>,
    /// Taken only to add a flag that has no counter yet, never to count.
    grow: Mutex<()>,
}

impl UsageLedger {
    /// An empty ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Count one answer of a flag at `now` (Unix seconds). A known flag costs one atomic load, two lookups and two
    /// atomic updates: no lock and no allocation.
    pub fn count(&self, flag_set: &str, flag: &str, now: i64) {
        let table = self.table.load();
        let slot = table.get(flag_set).and_then(|flags| flags.get(flag));
        match slot {
            Some(slot) => Self::add(slot, 1, now),
            None => self.add_flag(flag_set, flag, now),
        }
    }

    fn add(slot: &Slot, by: i64, now: i64) {
        slot.count.fetch_add(by, Ordering::Relaxed);
        slot.last.fetch_max(now, Ordering::Relaxed);
    }

    fn add_flag(&self, flag_set: &str, flag: &str, now: i64) {
        let _guard = self.grow.lock().unwrap_or_else(PoisonError::into_inner);
        let current = self.table.load_full();
        let existing = current.get(flag_set).and_then(|flags| flags.get(flag));
        if let Some(slot) = existing {
            Self::add(slot, 1, now);
            return;
        }
        let mut next: Table = (*current).clone();
        let slot = Arc::new(Slot::default());
        Self::add(&slot, 1, now);
        next.entry(flag_set.to_owned())
            .or_default()
            .insert(flag.to_owned(), slot);
        self.table.store(Arc::new(next));
    }

    /// Hand over every flag used since the last drain, in flag set then flag order, and start the counters again.
    #[must_use]
    pub fn drain(&self) -> Vec<UsageRecord> {
        let table = self.table.load();
        let mut out = Vec::new();
        for (flag_set, flags) in table.iter() {
            for (flag, slot) in flags {
                let count = slot.count.swap(0, Ordering::Relaxed);
                if count > 0 {
                    out.push(UsageRecord {
                        flag_set: flag_set.clone(),
                        flag: flag.clone(),
                        count,
                        last_used: slot.last.load(Ordering::Relaxed),
                    });
                }
            }
        }
        out.sort_by(|a, b| (&a.flag_set, &a.flag).cmp(&(&b.flag_set, &b.flag)));
        out
    }
}
