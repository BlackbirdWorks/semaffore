//! The circuit breaker of one lookup segment (port of semaphore's `resolver/internal/breaker`): it counts consecutive
//! failed calls to the store and, once open, refuses calls until a cool-down has passed. Time is a monotonic offset
//! given by the caller (an injected clock).

use std::time::Duration;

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
/// let mut breaker = Breaker::new(BreakerTuning::new(Some(1), None));
/// let generation = breaker.allow(Duration::ZERO);
/// if let Some(generation) = generation {
///     breaker.record(generation, Outcome::Failure, Duration::ZERO);
/// }
/// assert_eq!(breaker.state(), BreakerState::Open);
/// assert_eq!(breaker.allow(Duration::from_secs(9)), None);
/// ```
#[derive(Debug, Clone)]
pub struct Breaker {
    tuning: BreakerTuning,
    state: BreakerState,
    opened_at: Duration,
    failures: u32,
    generation: u64,
    probing: bool,
}

impl Breaker {
    /// A closed breaker.
    #[must_use]
    pub const fn new(tuning: BreakerTuning) -> Self {
        Self {
            tuning,
            state: BreakerState::Closed,
            opened_at: Duration::ZERO,
            failures: 0,
            generation: 0,
            probing: false,
        }
    }

    /// The state now.
    #[must_use]
    pub const fn state(&self) -> BreakerState {
        self.state
    }

    /// The consecutive failures that a closed breaker has counted.
    #[must_use]
    pub const fn failures(&self) -> u32 {
        self.failures
    }

    const fn next_generation(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }

    /// May a call go to the store at `now`? `Some` holds the generation to report the result with. An open breaker
    /// whose cool-down has passed lets exactly one call through, the probe.
    pub fn allow(&mut self, now: Duration) -> Option<u64> {
        match self.state {
            BreakerState::Closed => {}
            BreakerState::Open => {
                if now.saturating_sub(self.opened_at) < self.tuning.cooldown {
                    return None;
                }
                self.state = BreakerState::HalfOpen;
                self.probing = true;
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

    /// Report the result of a call that [`Breaker::allow`] let through.
    pub const fn record(&mut self, generation: u64, outcome: Outcome, now: Duration) {
        if generation != self.generation {
            return;
        }
        match (self.state, outcome) {
            (BreakerState::Closed, Outcome::Success) => self.failures = 0,
            (BreakerState::Closed, Outcome::Failure) => {
                self.failures = self.failures.saturating_add(1);
                if self.failures >= self.tuning.failures {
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
        self.next_generation();
    }
}
