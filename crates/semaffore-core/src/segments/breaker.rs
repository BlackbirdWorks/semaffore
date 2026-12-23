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

/// The settings of the breakers (`segments.resolver.default.breakerFailures` and `breakerCooldown`).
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
pub enum Outcome {
    /// The store answered.
    Success,
    /// The call failed and left a lookup of the segment unanswered.
    Failure,
    /// The store could not tell, or nobody waited for the answer: it says nothing about the health of the store.
    Neutral,
}

/// Counts consecutive failed calls. Every change of state starts a new generation: a call carries the generation it was
/// allowed in, and a result of an older generation is ignored.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::segments::{Breaker, BreakerState, BreakerTuning, Outcome};
///
/// let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// let generation = breaker.allow(Duration::ZERO);
/// if let Some(generation) = generation {
///     breaker.record(generation, Outcome::Failure, Duration::ZERO);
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

    /// The consecutive failures that a closed breaker has counted.
    #[must_use]
    pub fn failures(&self) -> u32 {
        self.machine.load().failures
    }

    // one step of the machine; a step that changes nothing writes nothing
    fn change<R>(&self, step: impl Fn(&mut Machine) -> R) -> R {
        let mut current = self.machine.load_full();
        loop {
            let mut next = *current;
            let out = step(&mut next);
            if next == *current {
                return out;
            }
            let found = self.machine.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&found, &current) {
                return out;
            }
            current = Arc::clone(&found);
        }
    }

    /// May a call go to the store at `now`? `Some` holds the generation to report the result with. An open breaker
    /// whose cool-down has passed lets exactly one call through, the probe.
    pub fn allow(&self, now: Duration) -> Option<u64> {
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

    /// Report the result of a call that [`Breaker::allow`] let through.
    pub fn record(&self, generation: u64, outcome: Outcome, now: Duration) {
        self.change(|machine| machine.record(generation, outcome, now, self.tuning));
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
        outcome: Outcome,
        now: Duration,
        tuning: BreakerTuning,
    ) {
        if generation != self.generation {
            return;
        }
        match (self.state, outcome) {
            (BreakerState::Closed, Outcome::Success) => self.failures = 0,
            (BreakerState::Closed, Outcome::Failure) => {
                self.failures = self.failures.saturating_add(1);
                if self.failures >= tuning.failures {
                    self.open(now);
                }
            }
            (BreakerState::HalfOpen, Outcome::Success) => {
                self.state = BreakerState::Closed;
                self.failures = 0;
                self.probing = false;
                self.next_generation();
            }
            (BreakerState::HalfOpen, Outcome::Failure) => self.open(now),
            // the probe learned nothing: the next call may probe again
            (BreakerState::HalfOpen, Outcome::Neutral) => {
                self.probing = false;
                self.next_generation();
            }
            (BreakerState::Closed, Outcome::Neutral) | (BreakerState::Open, _) => {}
        }
    }

    const fn open(&mut self, now: Duration) {
        self.state = BreakerState::Open;
        self.opened_at = now;
        self.probing = false;
        self.revived = false;
        self.next_generation();
    }
}
