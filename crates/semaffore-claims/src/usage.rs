//! The uses of one flag (or of one whole flag set) between two takes.

#[cfg(loom)]
use loom::sync::atomic::AtomicI64;
#[cfg(not(loom))]
use std::sync::atomic::AtomicI64;

use std::sync::atomic::Ordering;

/// Uses counted since the last take, and the latest time of them. Many requests add at once with no lock; takes come
/// one at a time (the usage ledger holds its lock over each).
///
/// # Examples
///
/// ```
/// use semaffore_claims::UsageSlot;
///
/// let slot = UsageSlot::default();
/// slot.add(1, 1_700_000_000);
/// slot.add(2, 1_700_000_005);
/// assert_eq!(slot.take(0), (3, 1_700_000_005));
/// assert_eq!(slot.take(1_700_000_005), (0, 1_700_000_005));
/// ```
#[derive(Debug, Default)]
pub struct UsageSlot {
    count: AtomicI64,
    /// Unix seconds of the latest use since a take read it; zero for none.
    last: AtomicI64,
}

impl UsageSlot {
    /// Count `by` uses at `now` (Unix seconds).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_claims::UsageSlot;
    ///
    /// let slot = UsageSlot::default();
    /// slot.add(1, 7);
    /// assert_eq!(slot.take(0), (1, 7));
    /// ```
    #[inline]
    pub fn add(&self, by: i64, now: i64) {
        if self.last.load(Ordering::Relaxed) < now {
            self.last.fetch_max(now, Ordering::Relaxed);
        }
        // `Release`, with the `Acquire` of the take: the take that has this count also sees its time
        self.count.fetch_add(by, Ordering::Release);
    }

    /// Take the uses counted since the last take, and the latest use of them; `before` is the latest use that the take
    /// before this one gave. The count starts again from zero.
    ///
    /// A request writes its time and then adds its count, so a count taken with no time beside it is of a request whose
    /// time the take before already had: `before` is that time or a later one. A take that finds no use leaves the time
    /// where it is: it may be of a request that has not counted yet, and no record would carry it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_claims::UsageSlot;
    ///
    /// assert_eq!(UsageSlot::default().take(7), (0, 7));
    /// ```
    #[must_use]
    #[inline]
    pub fn take(&self, before: i64) -> (i64, i64) {
        let count = self.count.swap(0, Ordering::Acquire);
        if count == 0 {
            return (0, before);
        }
        let last = match self.last.swap(0, Ordering::Relaxed) {
            0 => before,
            since => since,
        };
        (count, last)
    }
}
