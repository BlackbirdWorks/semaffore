//! A feature of the store that was refused (a user with no `MULTI` or `EXEC`), and the schedule on which it is tried
//! again: after the first wait, then after twice the wait of the try before, up to a cap (semaphore `recheck`).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sync::{AtomicBool, AtomicU64};

/// The claim of the one try that is due.
///
/// [`Retry::failed`] or [`Retry::restored`] ends it with the answer of the try; dropped with neither (a panic, a task that is ended) it is counted, the schedule stays as it was, and the next try
/// can be claimed.
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::Recheck;
///
/// let recheck = Recheck::new(true, Duration::ZERO, Duration::ZERO);
/// assert!(recheck.refuse(Duration::ZERO));
/// drop(recheck.claim(|| Duration::ZERO));
/// assert_eq!(recheck.tries(), 1);
/// assert!(recheck.claim(|| Duration::ZERO).is_some());
/// ```
#[derive(Debug)]
#[must_use = "dropping the retry says that the try had no answer"]
pub struct Retry {
    of: Arc<Recheck>,
    /// The time this try was due, given back when it had no answer.
    due: u64,
    answered: bool,
}

impl Retry {
    /// The try did not bring the feature back: the next one is twice as far from `now`, to the cap.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// let second = Duration::from_secs(1);
    /// let recheck = Recheck::new(true, second, second * 15);
    /// assert!(recheck.refuse(Duration::ZERO));
    /// if let Some(retry) = recheck.claim(|| second) {
    ///     retry.failed(second);
    /// }
    /// assert!(recheck.claim(|| second * 2).is_none());
    /// assert!(recheck.claim(|| second * 3).is_some());
    /// ```
    pub fn failed(mut self, now: Duration) {
        self.answered = true;
        let recheck = &self.of;
        recheck.tries.fetch_add(1, Ordering::Relaxed);
        let wait = next_wait(recheck.wait_ms.load(Ordering::Relaxed), recheck.cap);
        recheck.arm(now, wait);
    }

    /// The try ran: the feature is in use again.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// let recheck = Recheck::new(true, Duration::ZERO, Duration::ZERO);
    /// assert!(recheck.refuse(Duration::ZERO));
    /// if let Some(retry) = recheck.claim(|| Duration::ZERO) {
    ///     retry.restored();
    /// }
    /// assert!(recheck.on());
    /// ```
    pub fn restored(mut self) {
        self.answered = true;
        self.of.tries.fetch_add(1, Ordering::Relaxed);
        self.of.on.store(true, Ordering::Relaxed);
    }
}

impl Drop for Retry {
    fn drop(&mut self) {
        if !self.answered {
            self.of.tries.fetch_add(1, Ordering::Relaxed);
            self.of.due_ms.store(self.due, Ordering::Release);
        }
    }
}

/// Whether the feature is in use, and when a refused one is tried again. Every time is a value of the caller: the time
/// since a start that the caller keeps.
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::Recheck;
///
/// let minute = Duration::from_secs(60);
/// let recheck = Recheck::new(true, minute, minute * 15);
/// assert!(recheck.refuse(Duration::ZERO));
/// assert!(recheck.claim(|| Duration::ZERO).is_none(), "not before the first wait");
/// let Some(retry) = recheck.claim(|| minute) else {
///     return;
/// };
/// assert!(recheck.claim(|| minute).is_none(), "one try at a time");
/// retry.restored();
/// assert!(recheck.on());
/// assert_eq!(recheck.tries(), 1);
/// ```
#[derive(Debug)]
pub struct Recheck {
    on: AtomicBool,
    /// When the next try is due, or [`NOT_ARMED`]. The claim is the compare-and-swap that takes this word, so a try
    /// is claimed only for the very time that was found due.
    due_ms: AtomicU64,
    wait_ms: AtomicU64,
    tries: AtomicU64,
    first: Duration,
    cap: Duration,
}

/// No try is due: the feature is in use or was never refused, or a try is claimed.
const NOT_ARMED: u64 = u64::MAX;

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

fn initial_wait(first: Duration, cap: Duration) -> Duration {
    first.min(cap)
}

fn next_wait(wait_ms: u64, cap: Duration) -> Duration {
    Duration::from_millis(wait_ms).saturating_mul(2).min(cap)
}

fn due_at(now: Duration, ms: u64) -> u64 {
    millis(now).saturating_add(ms).min(NOT_ARMED - 1)
}

impl Recheck {
    /// A feature that is in use when `on`, and otherwise stays unused: it was never refused, so it is never tried.
    /// `first` is the wait before the first try of a refused one, `cap` the longest wait.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// let recheck = Recheck::new(false, Duration::ZERO, Duration::ZERO);
    /// assert!(!recheck.refuse(Duration::ZERO));
    /// ```
    #[must_use]
    pub fn new(on: bool, first: Duration, cap: Duration) -> Arc<Self> {
        Arc::new(Self {
            on: AtomicBool::new(on),
            due_ms: AtomicU64::new(NOT_ARMED),
            wait_ms: AtomicU64::new(0),
            tries: AtomicU64::new(0),
            first: initial_wait(first, cap),
            cap,
        })
    }

    /// Is the feature in use?
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// assert!(Recheck::new(true, Duration::ZERO, Duration::ZERO).on());
    /// ```
    #[must_use]
    pub fn on(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    /// The tries that have ended.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// assert_eq!(Recheck::new(true, Duration::ZERO, Duration::ZERO).tries(), 0);
    /// ```
    #[must_use]
    pub fn tries(&self) -> u64 {
        self.tries.load(Ordering::Relaxed)
    }

    /// The store refused the feature at `now`: it is off and the first try is armed. True for the one caller that turned
    /// it off, which tells it.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// let recheck = Recheck::new(true, Duration::ZERO, Duration::ZERO);
    /// assert!(recheck.refuse(Duration::ZERO));
    /// assert!(!recheck.refuse(Duration::ZERO));
    /// ```
    #[must_use]
    pub fn refuse(&self, now: Duration) -> bool {
        // a compare-and-swap, not a swap: a caller that did not turn it off writes nothing
        let first = self
            .on
            .compare_exchange(true, false, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok();
        if first {
            self.arm(now, self.first);
        }
        first
    }

    fn arm(&self, now: Duration, wait: Duration) {
        let ms = millis(wait);
        self.wait_ms.store(ms, Ordering::Relaxed);
        let due = due_at(now, ms);
        // released to the claimant, which then reads this wait
        self.due_ms.store(due, Ordering::Release);
    }

    /// Is a try due at `now`? The one caller that gets it makes it.
    ///
    /// This is asked before every send to the store, so while nothing is armed it costs one atomic load and `now`, which
    /// reads the clock of the caller, is not called.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::Recheck;
    ///
    /// let recheck = Recheck::new(true, Duration::ZERO, Duration::ZERO);
    /// assert!(recheck.claim(|| Duration::ZERO).is_none(), "nothing was refused");
    /// ```
    #[must_use]
    pub fn claim(self: &Arc<Self>, now: impl FnOnce() -> Duration) -> Option<Retry> {
        let due = self.due_ms.load(Ordering::Acquire);
        if due == NOT_ARMED || millis(now()) < due {
            return None;
        }
        self.due_ms
            .compare_exchange(due, NOT_ARMED, Ordering::AcqRel, Ordering::Relaxed)
            .ok()
            .map(|due| Retry {
                of: Arc::clone(self),
                due,
                answered: false,
            })
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Once armed with `first` and `cap` in `1ms..=34 years`, the initial wait and one doubling of it never exceed `cap`, never reach zero, and `due_at` never equals `NOT_ARMED`.
    #[kani::proof]
    fn retry_wait_never_exceeds_cap_or_zero() {
        let first_s: u64 = kani::any();
        let cap_s: u64 = kani::any();
        let now_s: u64 = kani::any();
        let max_s: u64 = 1_u64 << 30;
        kani::assume((1..=max_s).contains(&first_s) && (1..=max_s).contains(&cap_s));
        kani::assume(now_s <= max_s);
        let first = Duration::from_secs(first_s);
        let cap = Duration::from_secs(cap_s);
        let now = Duration::from_secs(now_s);

        let first_ms = millis(initial_wait(first, cap));
        assert!(first_ms >= 1);
        assert!(Duration::from_millis(first_ms) <= cap);

        let stepped = next_wait(first_ms, cap);
        let stepped_ms = millis(stepped);
        assert!(stepped <= cap);
        assert!(stepped_ms >= 1);
        assert!(due_at(now, stepped_ms) != NOT_ARMED);
    }

    /// For any `now` and any `ms`, `due_at` never produces `NOT_ARMED` so an armed retry stays claimable.
    #[kani::proof]
    fn retry_due_never_not_armed() {
        let now_s: u64 = kani::any();
        let now_n: u32 = kani::any();
        let ms: u64 = kani::any();
        kani::assume(now_n < 1_000_000_000);
        let due = due_at(Duration::new(now_s, now_n), ms);
        assert!(due < NOT_ARMED);
    }
}
