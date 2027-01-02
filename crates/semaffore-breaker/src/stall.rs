//! When a client whose calls are not answered is to be made again: enough unanswered calls, far enough apart, one new
//! client at a time and a pause between them.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sync::{AtomicBool, AtomicU64};

/// The unanswered calls that make a client be made again: one or two come of a slow moment.
const CALLS: u32 = 3;
/// An unanswered call this long after the one before it starts the count again: faults hours apart are not one stall.
/// Long, so that a segment read every few minutes still gets to [`CALLS`].
const FORGET: Duration = Duration::from_mins(10);
/// A call that was not answered for this long counts for [`CALLS`]: far past what a serving node takes, and the usage
/// flush then needs one bound of its own, not three.
const LONG: Duration = Duration::from_secs(5);
/// The counted calls must lie this far apart: calls of one short pause are dropped together and say nothing more
/// than one.
const SPAN: Duration = Duration::from_secs(1);
/// The least time between two new clients: a new one needs the connect timeout and the cluster may not have promoted
/// a replica yet.
const PAUSE: Duration = Duration::from_secs(10);

/// The counted calls and the time of the first: the count in the high 16 bits, the milliseconds below.
#[derive(Clone, Copy)]
struct Tally {
    count: u32,
    first: u64,
}

const FIRST_BITS: u32 = 48;
const FIRST_MASK: u64 = (1 << FIRST_BITS) - 1;

impl Tally {
    fn of(word: u64) -> Self {
        Self {
            count: u32::try_from(word >> FIRST_BITS).unwrap_or(u32::MAX),
            first: word & FIRST_MASK,
        }
    }

    fn word(self) -> u64 {
        (u64::from(self.count.min(u32::from(u16::MAX))) << FIRST_BITS) | (self.first & FIRST_MASK)
    }

    /// One more call counted at `at`; `fresh` drops what was counted before.
    const fn add(self, add: u32, at: u64, fresh: bool) -> Self {
        let before = if fresh { 0 } else { self.count };
        Self {
            count: before.saturating_add(add),
            first: if before == 0 { at } else { self.first },
        }
    }
}

/// The unanswered calls of one client. Atomics, as a request reaches this. Every time is a value of the caller: the
/// time since a start that the caller keeps.
#[derive(Debug, Default)]
pub struct Stall {
    /// The count and when the first call of it was counted, in one word ([`Tally`]): two words could be read
    /// half updated.
    tally: AtomicU64,
    /// A new client is being made.
    running: AtomicBool,
    /// When the last one was begun, in milliseconds after the start, plus one; zero for never.
    made: AtomicU64,
    /// When the last unanswered call was counted, in the same form.
    last: AtomicU64,
}

/// The claim on the one new client that is being made: given back when it is dropped, however the making ends.
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
/// use semaffore_breaker::Stall;
///
/// let stall = Arc::new(Stall::default());
/// let long = Duration::from_secs(5);
/// let claim = stall.unanswered(Duration::ZERO, long);
/// assert!(claim.is_some());
/// assert!(stall.unanswered(long * 12, long).is_none(), "one at a time");
/// drop(claim);
/// assert!(stall.unanswered(long * 12, long).is_some());
/// ```
#[derive(Debug)]
#[must_use = "dropping the claim says that the new client is made"]
pub struct Remake(Arc<Stall>);

impl Drop for Remake {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::Release);
    }
}

impl Stall {
    /// Did a call that got no answer wait long enough to say something of the store? `bound` is the shortest bound of
    /// a call (`lookupTimeout`). Half of it, not all: a call dropped at its deadline began a little after the deadline
    /// was set. A call that its caller gave up sooner says nothing.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Stall;
    ///
    /// let bound = Duration::from_millis(100);
    /// assert!(Stall::counts(Duration::from_millis(50), bound));
    /// assert!(!Stall::counts(Duration::from_millis(49), bound));
    /// ```
    #[must_use]
    pub fn counts(waited: Duration, bound: Duration) -> bool {
        waited >= bound.checked_div(2).unwrap_or_default()
    }

    /// Is the server to be asked once more (a `PING`) before the client is replaced? A slow server and a silent one
    /// look the same to calls dropped at their bound; a call that waited very long needs no second question.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Stall;
    ///
    /// assert!(Stall::asks_first(Duration::from_millis(100)));
    /// assert!(!Stall::asks_first(Duration::from_secs(5)));
    /// ```
    #[must_use]
    pub fn asks_first(waited: Duration) -> bool {
        waited < LONG
    }

    /// The server answered: what was counted before says nothing of this connection.
    ///
    /// ```
    /// use semaffore_breaker::Stall;
    ///
    /// Stall::default().answered();
    /// ```
    pub fn answered(&self) {
        self.tally.store(0, Ordering::Relaxed);
    }

    /// Counts a call that was not answered at `now` after `waited`. The one caller that gets the claim makes the
    /// client again, and drops the claim when that has ended.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_breaker::Stall;
    ///
    /// let stall = Arc::new(Stall::default());
    /// let waited = Duration::from_millis(100);
    /// assert!(stall.unanswered(Duration::ZERO, waited).is_none());
    /// assert!(stall.unanswered(Duration::ZERO, waited).is_none());
    /// assert!(stall.unanswered(Duration::from_secs(1), waited).is_some());
    /// ```
    #[must_use]
    pub fn unanswered(self: &Arc<Self>, now: Duration, waited: Duration) -> Option<Remake> {
        let at = u64::try_from(now.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let last = self.last.swap(at, Ordering::Relaxed);
        let fresh = last != 0 && u128::from(at.saturating_sub(last)) > FORGET.as_millis();
        let add = if waited >= LONG { CALLS } else { 1 };
        // the closure always gives a value, so the update cannot be refused
        let (Ok(before) | Err(before)) =
            self.tally
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |word| {
                    Some(Tally::of(word).add(add, at, fresh).word())
                });
        let counted = Tally::of(before).add(add, at, fresh);
        let spread = u128::from(at.saturating_sub(counted.first));
        if counted.count < CALLS
            || (waited < LONG && spread < SPAN.as_millis())
            // a compare-and-swap, not a swap: a caller that loses the claim writes nothing
            || self
                .running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
        {
            return None;
        }
        let made = self.made.load(Ordering::Relaxed);
        if made != 0 && u128::from(at.saturating_sub(made)) < PAUSE.as_millis() {
            self.running.store(false, Ordering::Release);
            return None;
        }
        self.made.store(at, Ordering::Relaxed);
        self.tally.store(0, Ordering::Relaxed);
        Some(Remake(Arc::clone(self)))
    }
}
