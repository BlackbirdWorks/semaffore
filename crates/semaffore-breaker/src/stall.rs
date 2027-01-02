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

/// The counted calls, how far apart they lie and when the last one was counted, in one word: the count in the high 4
/// bits, the spread below it in 12 bits, the time in milliseconds in the 48 below. One word, so that a call decides
/// about the ones before it and counts itself in one step: with the time of the last call in a word of its own, a call
/// that came with the first one after a long quiet was added to the stale count.
#[derive(Clone, Copy)]
struct Tally {
    count: u64,
    /// From the first counted call to the last, no further than [`SPAN`]: only whether it is reached matters.
    spread: u64,
    last: u64,
}

const LAST_BITS: u32 = 48;
const SPREAD_BITS: u32 = 12;
const LAST_MASK: u64 = (1 << LAST_BITS) - 1;
const SPREAD_MASK: u64 = (1 << SPREAD_BITS) - 1;

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl Tally {
    const fn of(word: u64) -> Self {
        Self {
            count: word >> (LAST_BITS + SPREAD_BITS),
            spread: (word >> LAST_BITS) & SPREAD_MASK,
            last: word & LAST_MASK,
        }
    }

    const fn word(self) -> u64 {
        (self.count << (LAST_BITS + SPREAD_BITS))
            | (self.spread << LAST_BITS)
            | (self.last & LAST_MASK)
    }

    /// One more call counted at `at`, as `add` calls; one long after the last drops what was counted before.
    fn add(self, add: u32, at: u64) -> Self {
        // past 2^48 ms (about 8,900 years) `since` stays 0, so short calls no longer reach the span
        let at = at.min(LAST_MASK);
        let since = at.saturating_sub(self.last);
        let stale = self.count == 0 || since > millis(FORGET);
        let (before, spread, last) = if stale {
            (0, 0, at)
        } else {
            (
                self.count,
                self.spread.saturating_add(since).min(millis(SPAN)),
                self.last.max(at),
            )
        };
        Self {
            count: before.saturating_add(u64::from(add)).min(u64::from(CALLS)),
            spread,
            last,
        }
    }
}

/// The unanswered calls of one client. Atomics, as a request reaches this. Every time is a value of the caller: the
/// time since a start that the caller keeps.
#[derive(Debug, Default)]
pub struct Stall {
    /// What was counted ([`Tally`]).
    tally: AtomicU64,
    /// A new client is being made.
    running: AtomicBool,
    /// When the last one was begun, in milliseconds after the start, plus one; zero for never.
    made: AtomicU64,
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
        if self.tally.load(Ordering::Relaxed) != 0 {
            self.tally.store(0, Ordering::Relaxed);
        }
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
        let add = if waited >= LONG { CALLS } else { 1 };
        // the closure always gives a value, so the update cannot be refused
        let (Ok(before) | Err(before)) =
            self.tally
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |word| {
                    Some(Tally::of(word).add(add, at).word())
                });
        let counted = Tally::of(before).add(add, at);
        if counted.count < u64::from(CALLS)
            || (waited < LONG && counted.spread < millis(SPAN))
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

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every valid field triple, pack and unpack round-trips with no field overflowing into its neighbor; for every word, unpack and pack is the identity.
    #[kani::proof]
    fn tally_pack_unpack_roundtrip() {
        let count: u64 = kani::any();
        let spread: u64 = kani::any();
        let last: u64 = kani::any();
        kani::assume(count <= 15);
        kani::assume(spread <= SPREAD_MASK);
        kani::assume(last <= LAST_MASK);
        let tally = Tally {
            count,
            spread,
            last,
        };
        let back = Tally::of(tally.word());
        assert!(back.count == count && back.spread == spread && back.last == last);

        let word: u64 = kani::any();
        assert!(Tally::of(word).word() == word);
    }

    /// For every packed word, every increment in `{1, CALLS}`, and every timestamp fitting in 48 bits, `Tally::add` keeps every field within its bit width and round-trips through `word`.
    #[kani::proof]
    fn tally_add_preserves_field_bounds() {
        let word: u64 = kani::any();
        let add: u32 = if kani::any() { 1 } else { CALLS };
        let at: u64 = kani::any();
        kani::assume(at <= LAST_MASK);
        let next = Tally::of(word).add(add, at);
        assert!(next.count <= u64::from(CALLS));
        assert!(next.spread <= millis(SPAN));
        assert!(next.last <= LAST_MASK);
        let back = Tally::of(next.word());
        assert!(back.count == next.count && back.spread == next.spread && back.last == next.last);
    }

    /// For every packed word and arbitrary `Duration` (converted the way `Stall::unanswered` does), `Tally::add` keeps `last` within 48 bits and preserves exact timestamp round-trip.
    #[kani::proof]
    fn tally_add_arbitrary_now_roundtrip() {
        let word: u64 = kani::any();
        let secs: u64 = kani::any();
        let nanos: u32 = kani::any();
        kani::assume(nanos < 1_000_000_000);
        let now = Duration::new(secs, nanos);
        let at = u64::try_from(now.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let next = Tally::of(word).add(1, at);
        let back = Tally::of(next.word());
        assert!(back.last == next.last);
    }

    /// For every `waited` and `bound`, `Stall::counts` never panics and is monotone in `waited`.
    #[kani::proof]
    fn stall_counts_no_panic_and_monotone() {
        let w1_s: u64 = kani::any();
        let w1_n: u32 = kani::any();
        let w2_s: u64 = kani::any();
        let w2_n: u32 = kani::any();
        let b_s: u64 = kani::any();
        let b_n: u32 = kani::any();
        kani::assume(w1_n < 1_000_000_000 && w2_n < 1_000_000_000 && b_n < 1_000_000_000);
        let w1 = Duration::new(w1_s, w1_n);
        let w2 = Duration::new(w2_s, w2_n);
        let bound = Duration::new(b_s, b_n);
        kani::assume(w1 <= w2);
        if Stall::counts(w1, bound) {
            assert!(Stall::counts(w2, bound));
        }
    }
}
