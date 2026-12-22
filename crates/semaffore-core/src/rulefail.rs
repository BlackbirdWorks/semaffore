//! Telling the rules that could not be evaluated (semaphore `evaluateJSONLogicQuery`: an error is logged at error
//! level and the rule does not match).
//!
//! Port of semaphore `flagdef/failure_log.go`. A context can make a rule fail at will, so a line for every failing
//! evaluation would let a caller fill the log: the first five failures of each second are told and the others counted,
//! and the first line of the next second says how many were left out. The relay has one [`RuleFailureLog`], shared by
//! every flag set and every load, so nothing is held for each flag. The request path reads nothing here when no rule
//! failed.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_eval::RuleFailure;

use crate::ratelimit::{Elapsed, Monotonic};

/// How many failures are told in one second.
const BUDGET: u32 = 5;

/// The second that is running: when it started, the lines told in it and the failures left out of it.
#[derive(Debug, Default)]
struct Window {
    start: Option<Duration>,
    used: u32,
    dropped: u64,
}

/// The budget of the lines about failed rules, and the counter of all failures.
pub struct RuleFailureLog {
    counter: Arc<AtomicU64>,
    clock: Arc<dyn Elapsed>,
    // touched only by a failing evaluation; the lock keeps the count of a second exact at its turn
    window: Mutex<Window>,
}

impl std::fmt::Debug for RuleFailureLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuleFailureLog").finish_non_exhaustive()
    }
}

impl Default for RuleFailureLog {
    fn default() -> Self {
        Self::new(Arc::default())
    }
}

impl RuleFailureLog {
    /// A log with a whole budget, counting into `counter`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::rulefail::RuleFailureLog;
    ///
    /// let log = RuleFailureLog::new(Default::default());
    /// log.note("main", "flag", &[]);
    /// assert_eq!(log.counter().load(std::sync::atomic::Ordering::Relaxed), 0);
    /// ```
    #[must_use]
    pub fn new(counter: Arc<AtomicU64>) -> Self {
        Self {
            counter,
            clock: Arc::new(Monotonic::start()),
            window: Mutex::default(),
        }
    }

    /// The same log with its seconds measured on `clock`.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Elapsed>) -> Self {
        self.clock = clock;
        self
    }

    /// The counter of failures.
    #[must_use]
    pub const fn counter(&self) -> &Arc<AtomicU64> {
        &self.counter
    }

    /// Whether a failure now may be told, and how many the second before left out (semaphore `failureBudget.admit`).
    fn admit(&self) -> Option<u64> {
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.clock.elapsed();
        let new_second = window
            .start
            .is_none_or(|start| now.saturating_sub(start) >= Duration::from_secs(1));
        let left = if new_second {
            window.start = Some(now);
            window.used = 0;
            std::mem::take(&mut window.dropped)
        } else {
            0
        };
        let admitted = window.used < BUDGET;
        if admitted {
            window.used = window.used.saturating_add(1);
        } else {
            window.dropped = window.dropped.saturating_add(1);
        }
        drop(window);
        admitted.then_some(left)
    }

    /// Count the failures of one evaluation and tell those the budget admits. Nothing happens for no failure. The line
    /// names the place only: never the targeting key, an attribute or the rule document.
    pub fn note(&self, flag_set: &str, flag: &str, failures: &[RuleFailure]) {
        for failure in failures {
            self.counter.fetch_add(1, Ordering::Relaxed);
            let Some(left) = self.admit() else {
                continue;
            };
            let suppressed = (left > 0).then_some(left);
            if failure.limit {
                tracing::error!(
                    flag_set,
                    flag,
                    rule_index = failure.rule_index,
                    suppressed,
                    "the jsonlogic query needs more work or memory than the limit allows: it does not match"
                );
            } else {
                tracing::error!(
                    flag_set,
                    flag,
                    rule_index = failure.rule_index,
                    suppressed,
                    "error while evaluating the jsonlogic query: it does not match"
                );
            }
        }
    }
}

/// Two logs are equal only when they are the same log: the budget is not part of the content of a flag set.
impl PartialEq for RuleFailureLog {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
