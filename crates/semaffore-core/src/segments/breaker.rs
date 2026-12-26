//! The circuit breaker of one lookup segment (port of semaphore's `resolver/internal/breaker`): it counts consecutive
//! failed calls to the store and, once open, refuses calls until a cool-down has passed. Time is a monotonic offset
//! given by the caller (an injected clock).

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;

/// Consecutive failed calls that open a breaker by default (semaphore `DefaultBreakerFailures`).
const DEFAULT_FAILURES: u32 = 5;
/// How long a breaker stays open by default (semaphore `DefaultBreakerCooldown`).
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(10);

/// The settings of the breakers (`failures` and `cooldown` of `segments.resolver.default.breaker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

/// What a [`Breaker`] is at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Machine {
    state: BreakerState,
    opened_at: Duration,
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
            machine: ArcSwap::from_pointee(Machine {
                state: BreakerState::Closed,
                opened_at: Duration::ZERO,
                failures: 0,
                timed_out: false,
                generation: 0,
                probing: false,
                revived: false,
            }),
        }
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        self.machine.load().state
    }

    /// Why a call is refused at `now`; `None` once the breaker is closed. One load.
    pub(super) fn refusal(&self, now: Duration) -> Option<Refusal> {
        let machine = self.machine.load();
        let open_for = now.saturating_sub(machine.opened_at);
        let probe_in = match machine.state {
            BreakerState::Closed => return None,
            BreakerState::Open => self.tuning.cooldown.saturating_sub(open_for),
            BreakerState::HalfOpen => Duration::ZERO,
        };
        Some(Refusal {
            state: machine.state,
            timed_out: machine.timed_out,
            failures: machine.failures,
            open_for,
            probe_in,
        })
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
        self.admit(now).0
    }

    /// [`Breaker::allow`], with the state this call made the breaker enter.
    pub(super) fn admit(&self, now: Duration) -> (Option<u64>, Option<BreakerState>) {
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

    /// Report the result of a call that [`Breaker::allow`] let through. Returns the state the result made the breaker
    /// enter, if it changed.
    pub fn record(
        &self,
        generation: u64,
        outcome: CallOutcome,
        now: Duration,
    ) -> Option<BreakerState> {
        self.change(|machine| machine.record(generation, outcome, now, self.tuning))
            .1
    }
}

impl Machine {
    const fn next_generation(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }

    fn allow(&mut self, now: Duration, tuning: BreakerTuning) -> Option<u64> {
        match self.state {
            BreakerState::Closed => {}
            BreakerState::Open => {
                if !self.revived && now.saturating_sub(self.opened_at) < tuning.cooldown {
                    return None;
                }
                self.state = BreakerState::HalfOpen;
                self.probing = true;
                self.revived = false;
                self.next_generation();
            }
            BreakerState::HalfOpen => {
                if self.probing {
                    return None;
                }
                self.probing = true;
                self.next_generation();
            }
        }
        Some(self.generation)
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
