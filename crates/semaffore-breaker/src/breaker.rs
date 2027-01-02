//! The circuit breaker of one lookup segment (port of semaphore's `resolver/internal/breaker`): it counts consecutive
//! failed calls to the store and, once open, refuses calls until a cool-down has passed. Time is a monotonic offset
//! given by the caller (an injected clock).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sync::{ArcSwap, AtomicU64};

/// Consecutive failed calls that open a breaker by default (semaphore `DefaultBreakerFailures`).
const DEFAULT_FAILURES: u32 = 5;
/// How long a breaker stays open by default (semaphore `DefaultBreakerCooldown`).
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(10);

/// The settings of the breakers (`failures` and `cooldown` of `segments.resolver.default.breaker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct BreakerTuning {
    failures: u32,
    cooldown: Duration,
}

impl BreakerTuning {
    /// The configured values; one that is unset or zero takes semaphore's default (5 failures, 10 s).
    #[must_use]
    pub fn new(failures: Option<i64>, cooldown: Option<Duration>) -> Self {
        Self {
            failures: failures
                .filter(|n| *n > 0)
                .map_or(DEFAULT_FAILURES, |n| u32::try_from(n).unwrap_or(u32::MAX)),
            cooldown: cooldown
                .filter(|d| !d.is_zero())
                .unwrap_or(DEFAULT_COOLDOWN),
        }
    }
}

impl BreakerTuning {
    /// These settings with those given in their place; one that is unset or zero stays.
    ///
    /// ```
    /// use semaffore_breaker::BreakerTuning;
    ///
    /// let tuning = BreakerTuning::new(Some(3), None).overridden(None, None);
    /// assert_eq!(tuning.failures(), 3);
    /// ```
    #[must_use]
    pub fn overridden(self, failures: Option<i64>, cooldown: Option<Duration>) -> Self {
        Self {
            failures: failures
                .filter(|n| *n > 0)
                .map_or(self.failures, |n| u32::try_from(n).unwrap_or(u32::MAX)),
            cooldown: cooldown.filter(|d| !d.is_zero()).unwrap_or(self.cooldown),
        }
    }

    /// The consecutive failed calls that open the breaker.
    ///
    /// ```
    /// use semaffore_breaker::BreakerTuning;
    ///
    /// assert_eq!(BreakerTuning::new(Some(3), None).failures(), 3);
    /// ```
    #[must_use]
    pub const fn failures(&self) -> u32 {
        self.failures
    }

    /// How long it stays open before one probe.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::BreakerTuning;
    ///
    /// let second = Duration::from_secs(1);
    /// assert_eq!(BreakerTuning::new(None, Some(second)).cooldown(), second);
    /// ```
    #[must_use]
    pub const fn cooldown(&self) -> Duration {
        self.cooldown
    }
}

impl Default for BreakerTuning {
    fn default() -> Self {
        Self::new(None, None)
    }
}

/// The state of a breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    /// Every call goes through.
    Closed,
    /// No call goes to the store: the segment follows its `onError` at once.
    Open,
    /// One probe call is let through; its result closes or reopens the breaker.
    HalfOpen,
}

/// How a call to the store went for a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallOutcome {
    /// The store answered.
    Success,
    /// The call failed and left a lookup of the segment unanswered.
    Failure,
    /// A [`CallOutcome::Failure`] because no answer came in time.
    TimedOut,
    /// The store could not tell, or nobody waited for the answer: it says nothing about the health of the store.
    Neutral,
}

/// Why a breaker refuses a call, for the span of the lookup it refused.
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::{Breaker, BreakerTuning, CallOutcome, Refusal};
///
/// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// breaker.record_turn(0, CallOutcome::Failure, Duration::ZERO);
/// let refused: Option<Refusal> = breaker.would_refuse(Duration::ZERO);
/// assert_eq!(refused.map(|why| why.failures), Some(1));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refusal {
    /// The state that refused.
    pub state: BreakerState,
    /// The class of the failure that opened it.
    pub timed_out: bool,
    /// The consecutive failed calls, failed probes counted.
    pub failures: u32,
    /// The time since it opened.
    pub open_for: Duration,
    /// The time until a probe may go; zero in half open, where the probe is out.
    pub probe_in: Duration,
}

/// A state change that an operator is told of. A failed probe is none: the outage that opened the breaker goes on.
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::{Breaker, BreakerTuning, CallOutcome, Turn};
///
/// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// let (_, turn) = breaker.record_turn(0, CallOutcome::Failure, Duration::ZERO);
/// assert!(matches!(turn, Some(Turn::Opened { failures: 1, .. })));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turn {
    /// A closed breaker opened.
    Opened {
        /// Did the failure that opened it run out of time?
        timed_out: bool,
        /// The consecutive failed calls.
        failures: u32,
        /// How long it stays open.
        cooldown: Duration,
    },
    /// A probe closed it; `open_for` is counted from the opening, failed probes included.
    Closed {
        /// The time since it first opened.
        open_for: Duration,
    },
}

/// Counts consecutive failed calls. Every change of state starts a new generation: a call carries the generation it was
/// allowed in, and a result of an older generation is ignored.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome};
///
/// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// let generation = breaker.admit(Duration::ZERO).0.ok();
/// if let Some(generation) = generation {
///     breaker.record_turn(generation, CallOutcome::Failure, Duration::ZERO);
/// }
/// assert_eq!(breaker.state(), BreakerState::Open);
/// assert!(breaker.admit(Duration::from_secs(9)).0.is_err());
/// ```
///
/// It takes no lock: the whole state is one value that is swapped whole, a change is a compare and swap against the
/// value it was made from, and is made again from the newer one when another task won. So of the tasks that meet the
/// end of a cool-down together exactly one gets the probe.
#[derive(Debug)]
pub struct Breaker {
    tuning: BreakerTuning,
    machine: ArcSwap<Machine>,
    // the reconnects of the store when the breaker last looked while open
    reconnects_seen: AtomicU64,
}

/// What a [`Breaker`] is at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Machine {
    state: BreakerState,
    opened_at: Duration,
    // when it left closed: a failed probe moves `opened_at` only
    tripped_at: Duration,
    failures: u32,
    // did the last failure that opened it run out of time?
    timed_out: bool,
    generation: u64,
    probing: bool,
    // an open breaker may probe before its cool-down has passed, see `Breaker::revive`
    revived: bool,
}

impl Breaker {
    /// A closed breaker.
    #[must_use]
    pub fn new(tuning: BreakerTuning) -> Self {
        Self {
            tuning,
            reconnects_seen: AtomicU64::new(0),
            machine: ArcSwap::from_pointee(Machine {
                state: BreakerState::Closed,
                opened_at: Duration::ZERO,
                tripped_at: Duration::ZERO,
                failures: 0,
                timed_out: false,
                generation: 0,
                probing: false,
                revived: false,
            }),
        }
    }

    /// The settings it was made with.
    ///
    /// ```
    /// use semaffore_breaker::{Breaker, BreakerTuning};
    ///
    /// let breaker = Breaker::new(BreakerTuning::default());
    /// assert_eq!(breaker.tuning(), BreakerTuning::default());
    /// ```
    #[must_use]
    pub const fn tuning(&self) -> BreakerTuning {
        self.tuning
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        self.machine.load().state
    }

    /// The refusal [`Breaker::admit`] would give at `now`, with nothing changed: no probe is taken.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::{Breaker, BreakerTuning};
    ///
    /// let breaker = Breaker::new(BreakerTuning::default());
    /// assert_eq!(breaker.would_refuse(Duration::ZERO), None);
    /// ```
    #[must_use]
    pub fn would_refuse(&self, now: Duration) -> Option<Refusal> {
        let mut machine = **self.machine.load();
        machine.allow(now, self.tuning).err()
    }

    // one step of the machine; a step that changes nothing writes nothing and bumps no Arc refcount
    fn change<R>(&self, step: impl Fn(&mut Machine) -> R) -> (R, Option<BreakerState>) {
        let first = self.machine.load();
        let mut next = **first;
        let out = step(&mut next);
        if next == **first {
            return (out, None);
        }
        drop(first);
        let mut current = self.machine.load_full();
        loop {
            let mut next = *current;
            let out = step(&mut next);
            if next == *current {
                return (out, None);
            }
            let found = self.machine.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&found, &current) {
                let entered = (next.state != current.state).then_some(next.state);
                return (out, entered);
            }
            current = Arc::clone(&found);
        }
    }

    /// May a call go to the store at `now`? `Ok` holds the generation to report the result with. An open breaker
    /// whose cool-down has passed lets exactly one call through, the probe.
    ///
    /// The answer comes with the state this call made the breaker enter. A refusal is of the very state that
    /// refused, so what the breaker does afterwards changes nothing of it.
    ///
    /// # Errors
    ///
    /// The [`Refusal`] when no call may go: open before its cool-down has passed, or the probe is out.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::{Breaker, BreakerTuning};
    ///
    /// let breaker = Breaker::new(BreakerTuning::default());
    /// assert_eq!(breaker.admit(Duration::ZERO), (Ok(0), None));
    /// ```
    pub fn admit(&self, now: Duration) -> (Result<u64, Refusal>, Option<BreakerState>) {
        self.change(|machine| machine.allow(now, self.tuning))
    }

    /// The store is known to answer again (semaphore `Revive`): an open breaker lets the probe through at the next
    /// [`Breaker::admit`], without the rest of the cool-down. It changes nothing in another state, and only the result
    /// of the probe closes the breaker.
    pub fn revive(&self) {
        self.change(|machine| {
            if machine.state == BreakerState::Open {
                machine.revived = true;
            }
        });
    }

    /// [`Breaker::revive`], once for each reconnect of the store: `reconnects` tells how often it has opened its lost
    /// connection again (`None`: there is no store to ask), a count that only grows: one that is not above the highest
    /// told revives nothing. It is asked only while the breaker is open.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::{Breaker, BreakerTuning, CallOutcome};
    ///
    /// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
    /// breaker.record_turn(0, CallOutcome::Failure, Duration::ZERO);
    /// breaker.revive_after(|| Some(1));
    /// assert!(breaker.admit(Duration::ZERO).0.is_ok());
    /// ```
    pub fn revive_after(&self, reconnects: impl FnOnce() -> Option<u64>) {
        if self.state() != BreakerState::Open {
            return;
        }
        let Some(reconnects) = reconnects() else {
            return;
        };
        // the count only grows: a caller that read it before another one told a newer count has nothing to add, and
        // must not set the seen one back, or the newer count would revive a second time
        if self
            .reconnects_seen
            .fetch_max(reconnects, Ordering::Relaxed)
            < reconnects
        {
            self.revive();
        }
    }

    /// Report the result of a call that [`Breaker::admit`] let through. Returns the state the result made the breaker
    /// enter, if it changed, and the change to tell of. The compare and swap gives each change to one caller.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_breaker::{Breaker, BreakerTuning, CallOutcome};
    ///
    /// let breaker = Breaker::new(BreakerTuning::default());
    /// assert_eq!(breaker.record_turn(0, CallOutcome::Success, Duration::ZERO), (None, None));
    /// ```
    pub fn record_turn(
        &self,
        generation: u64,
        outcome: CallOutcome,
        now: Duration,
    ) -> (Option<BreakerState>, Option<Turn>) {
        let ((was, is), entered) = self.change(|machine| {
            let was = machine.state;
            machine.record(generation, outcome, now, self.tuning);
            (was, *machine)
        });
        let turn = match (was, entered) {
            (BreakerState::Closed, Some(BreakerState::Open)) => Some(Turn::Opened {
                timed_out: is.timed_out,
                failures: is.failures,
                cooldown: self.tuning.cooldown,
            }),
            (BreakerState::HalfOpen, Some(BreakerState::Closed)) => Some(Turn::Closed {
                open_for: now.saturating_sub(is.tripped_at),
            }),
            _ => None,
        };
        (entered, turn)
    }
}

impl Machine {
    const fn next_generation(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }

    fn refusal(&self, now: Duration, tuning: BreakerTuning) -> Refusal {
        let open_for = now.saturating_sub(self.opened_at);
        Refusal {
            state: self.state,
            timed_out: self.timed_out,
            failures: self.failures,
            open_for,
            probe_in: if self.state == BreakerState::Open {
                tuning.cooldown.saturating_sub(open_for)
            } else {
                Duration::ZERO
            },
        }
    }

    fn allow(&mut self, now: Duration, tuning: BreakerTuning) -> Result<u64, Refusal> {
        match self.state {
            BreakerState::Closed => {}
            BreakerState::Open => {
                if !self.revived && now.saturating_sub(self.opened_at) < tuning.cooldown {
                    return Err(self.refusal(now, tuning));
                }
                self.state = BreakerState::HalfOpen;
                self.probing = true;
                self.revived = false;
                self.next_generation();
            }
            BreakerState::HalfOpen => {
                if self.probing {
                    return Err(self.refusal(now, tuning));
                }
                self.probing = true;
                self.next_generation();
            }
        }
        Ok(self.generation)
    }

    const fn record(
        &mut self,
        generation: u64,
        outcome: CallOutcome,
        now: Duration,
        tuning: BreakerTuning,
    ) {
        if generation != self.generation {
            return;
        }
        match (self.state, outcome) {
            (BreakerState::Closed, CallOutcome::Success) => self.failures = 0,
            (BreakerState::Closed, CallOutcome::Failure | CallOutcome::TimedOut) => {
                self.failures = self.failures.saturating_add(1);
                if self.failures >= tuning.failures {
                    self.tripped_at = now;
                    self.open(now, matches!(outcome, CallOutcome::TimedOut));
                }
            }
            (BreakerState::HalfOpen, CallOutcome::Success) => {
                self.state = BreakerState::Closed;
                self.failures = 0;
                self.probing = false;
                self.next_generation();
            }
            (BreakerState::HalfOpen, CallOutcome::Failure | CallOutcome::TimedOut) => {
                self.failures = self.failures.saturating_add(1);
                self.open(now, matches!(outcome, CallOutcome::TimedOut));
            }
            // the probe learned nothing: the next call may probe again
            (BreakerState::HalfOpen, CallOutcome::Neutral) => {
                self.probing = false;
                self.next_generation();
            }
            (BreakerState::Closed, CallOutcome::Neutral) | (BreakerState::Open, _) => {}
        }
    }

    const fn open(&mut self, now: Duration, timed_out: bool) {
        self.state = BreakerState::Open;
        self.timed_out = timed_out;
        self.opened_at = now;
        self.probing = false;
        self.revived = false;
        self.next_generation();
    }
}
