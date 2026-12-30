//! The circuit breaker of one lookup segment (port of semaphore's `resolver/internal/breaker`): it counts consecutive
//! failed calls to the store and, once open, refuses calls until a cool-down has passed. Time is a monotonic offset
//! given by the caller (an injected clock).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;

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
    pub(super) fn overridden(self, failures: Option<i64>, cooldown: Option<Duration>) -> Self {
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
    /// use semaffore_core::BreakerTuning;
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
    /// use semaffore_core::BreakerTuning;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Refusal {
    pub(super) state: BreakerState,
    /// The class of the failure that opened it.
    pub(super) timed_out: bool,
    /// The consecutive failed calls, failed probes counted.
    pub(super) failures: u32,
    /// The time since it opened.
    pub(super) open_for: Duration,
    /// The time until a probe may go; zero in half open, where the probe is out.
    pub(super) probe_in: Duration,
}

/// A state change that an operator is told of. A failed probe is none: the outage that opened the breaker goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Turn {
    /// A closed breaker opened.
    Opened {
        timed_out: bool,
        failures: u32,
        cooldown: Duration,
    },
    /// A probe closed it; `open_for` is counted from the opening, failed probes included.
    Closed { open_for: Duration },
}

/// Counts consecutive failed calls. Every change of state starts a new generation: a call carries the generation it was
/// allowed in, and a result of an older generation is ignored.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::{Breaker, BreakerState, BreakerTuning, CallOutcome};
///
/// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// let generation = breaker.allow(Duration::ZERO);
/// if let Some(generation) = generation {
///     breaker.record(generation, CallOutcome::Failure, Duration::ZERO);
/// }
/// assert_eq!(breaker.state(), BreakerState::Open);
/// assert_eq!(breaker.allow(Duration::from_secs(9)), None);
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
    pub(super) const fn tuning(&self) -> BreakerTuning {
        self.tuning
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        self.machine.load().state
    }

    /// The refusal [`Breaker::admit`] would give at `now`, with nothing changed: no probe is taken.
    pub(super) fn would_refuse(&self, now: Duration) -> Option<Refusal> {
        let mut machine = **self.machine.load();
        machine.allow(now, self.tuning).err()
    }

    // one step of the machine; a step that changes nothing writes nothing
    fn change<R>(&self, step: impl Fn(&mut Machine) -> R) -> (R, Option<BreakerState>) {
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

    /// May a call go to the store at `now`? `Some` holds the generation to report the result with. An open breaker
    /// whose cool-down has passed lets exactly one call through, the probe.
    pub fn allow(&self, now: Duration) -> Option<u64> {
        self.admit(now).0.ok()
    }

    /// [`Breaker::allow`], with the state this call made the breaker enter. A refusal is of the very state that
    /// refused, so what the breaker does afterwards changes nothing of it.
    pub(super) fn admit(&self, now: Duration) -> (Result<u64, Refusal>, Option<BreakerState>) {
        self.change(|machine| machine.allow(now, self.tuning))
    }

    /// The store is known to answer again (semaphore `Revive`): an open breaker lets the probe through at the next
    /// [`Breaker::allow`], without the rest of the cool-down. It changes nothing in another state, and only the result
    /// of the probe closes the breaker.
    pub fn revive(&self) {
        self.change(|machine| {
            if machine.state == BreakerState::Open {
                machine.revived = true;
            }
        });
    }

    /// [`Breaker::revive`], once for each reconnect of the store: `reconnects` is how often it has opened its lost
    /// connection again.
    pub(super) fn revive_after(&self, reconnects: u64) {
        if self.reconnects_seen.swap(reconnects, Ordering::Relaxed) != reconnects {
            self.revive();
        }
    }

    /// Report the result of a call that [`Breaker::allow`] let through. Returns the state the result made the breaker
    /// enter, if it changed.
    pub fn record(
        &self,
        generation: u64,
        outcome: CallOutcome,
        now: Duration,
    ) -> Option<BreakerState> {
        self.record_turn(generation, outcome, now).0
    }

    /// [`Breaker::record`], with the change to tell of. The compare and swap gives each change to one caller.
    pub(super) fn record_turn(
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

#[cfg(test)]
mod tests {
    //! An admission with its refusal is not public.

    use super::{Breaker, BreakerState, BreakerTuning, CallOutcome, Refusal};
    use std::time::Duration;

    /// A probe that succeeds right after a lookup was refused changes nothing of what that lookup was told.
    #[test]
    fn a_refusal_is_of_the_admission_that_got_it() {
        let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
        let at = Duration::from_secs;
        breaker.record(0, CallOutcome::TimedOut, at(0));
        let probe = breaker.allow(at(10)).unwrap();
        let (refused, _) = breaker.admit(at(12));
        breaker.record(probe, CallOutcome::Success, at(12));
        assert_eq!(breaker.state(), BreakerState::Closed);
        let want = Refusal {
            state: BreakerState::HalfOpen,
            timed_out: true,
            failures: 1,
            open_for: at(12),
            probe_in: Duration::ZERO,
        };
        assert_eq!(refused, Err(want));
    }
}
