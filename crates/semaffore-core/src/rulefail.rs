//! Telling the rules that could not be evaluated (semaphore `evaluateJSONLogicQuery`: an error is logged at error
//! level and the rule does not match).
//!
//! Port of semaphore `flagdef/failure_log.go`. A context can make a rule fail at will, so a line for every failing
//! evaluation would let a caller fill the log: the first five failures of each second are told and the others counted,
//! and the first line of the next second says how many were left out. The relay has one [`RuleFailureLog`], shared by
//! every flag set and every load, so nothing is held for each flag. The request path reads nothing here when no rule
//! failed.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_eval::{RuleCost, RuleFailure};

use crate::ratelimit::{Elapsed, Monotonic};

/// How many failures are told in one second.
const BUDGET: u32 = 5;

/// The most flags whose failures are counted on their own, so that the series of the metric stay bounded.
pub const MAX_FLAG_SERIES: usize = 100;

/// The second that is running: when it started, the lines told in it and the failures left out of it.
#[derive(Debug, Default)]
struct Window {
    start: Option<Duration>,
    used: u32,
    dropped: u64,
    /// The failures of each flag, by flag set; at most [`MAX_FLAG_SERIES`] flags.
    flags: BTreeMap<String, BTreeMap<String, u64>>,
    series: usize,
    /// The failures of the flags over the cap.
    other: u64,
}

impl Window {
    fn count(&mut self, flag_set: &str, flag: &str) {
        if let Some(count) = self
            .flags
            .get_mut(flag_set)
            .and_then(|set| set.get_mut(flag))
        {
            *count = count.saturating_add(1);
        } else if self.series < MAX_FLAG_SERIES {
            self.series = self.series.saturating_add(1);
            self.flags
                .entry(flag_set.to_owned())
                .or_default()
                .insert(flag.to_owned(), 1);
        } else {
            self.other = self.other.saturating_add(1);
        }
    }
}

/// The failures of each flag, as of now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlagFailures {
    /// Flag set, flag and its failures, in name order.
    pub flags: Vec<(String, String, u64)>,
    /// The failures of the flags over the cap of [`MAX_FLAG_SERIES`].
    pub other: u64,
}

/// The budget of the lines about failed rules, and the counter of all failures.
pub struct RuleFailureLog {
    counter: Arc<AtomicU64>,
    clock: Arc<dyn Elapsed>,
    // touched only by a failing evaluation (and the metric export); the lock keeps the count of a second exact at its
    // turn
    window: Mutex<Window>,
    // one past the second of the last line about a costly rule: no lock, as a caller can make a rule costly at will
    costly_told: AtomicU64,
    over_budget: AtomicU64,
    most_steps: AtomicU64,
    most_nodes: AtomicU64,
}

/// What the rules of the relay did that an operator may have to look at; all zero while every rule is cheap and
/// evaluates.
///
/// # Examples
///
/// ```
/// use semaffore_core::RuleStats;
///
/// assert_eq!(RuleStats::default().failures, 0);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RuleStats {
    /// Rule evaluations that failed, for an error or a limit.
    pub failures: u64,
    /// Those of them that reached a limit of work or memory.
    pub over_budget: u64,
    /// Most steps one costly rule evaluation took ([`semaffore_eval::COSTLY_STEPS`]).
    pub most_steps: u64,
    /// Most nodes of a costly rule that was evaluated.
    pub most_nodes: u64,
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
    /// use semaffore_core::RuleFailureLog;
    ///
    /// let log = RuleFailureLog::new(Default::default());
    /// log.note("main", "flag", &[]);
    /// assert_eq!(log.stats().failures, 0);
    /// ```
    #[must_use]
    pub fn new(counter: Arc<AtomicU64>) -> Self {
        Self {
            counter,
            clock: Arc::new(Monotonic::start()),
            window: Mutex::default(),
            costly_told: AtomicU64::new(0),
            over_budget: AtomicU64::new(0),
            most_steps: AtomicU64::new(0),
            most_nodes: AtomicU64::new(0),
        }
    }

    /// The same log with its seconds measured on `clock`: for a caller that keeps one time source for its whole
    /// process, or that drives time itself. The budget of told failures renews each second of that clock.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{Monotonic, RuleFailureLog};
    ///
    /// let _log = RuleFailureLog::default().with_clock(Arc::new(Monotonic::start()));
    /// ```
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Elapsed>) -> Self {
        self.clock = clock;
        self
    }

    /// Whether a failure now may be told, and how many the second before left out (semaphore `failureBudget.admit`).
    fn admit(&self, flag_set: &str, flag: &str) -> Option<u64> {
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        window.count(flag_set, flag);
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

    /// Once all [`MAX_FLAG_SERIES`] series are taken, give back those of the flags that `served` no longer has.
    pub(crate) fn forget_unserved(&self, served: impl Fn(&str, &str) -> bool) {
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        if window.series < MAX_FLAG_SERIES {
            return;
        }
        for (set, flags) in &mut window.flags {
            flags.retain(|flag, _| served(set, flag));
        }
        window.flags.retain(|_, flags| !flags.is_empty());
        window.series = window.flags.values().map(BTreeMap::len).sum();
    }

    /// The failures of each flag, since the start or since its series was given back.
    ///
    /// ```
    /// use semaffore_core::RuleFailureLog;
    ///
    /// assert!(RuleFailureLog::default().by_flag().flags.is_empty());
    /// ```
    #[must_use]
    pub fn by_flag(&self) -> FlagFailures {
        let window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        FlagFailures {
            flags: window
                .flags
                .iter()
                .flat_map(|(set, flags)| {
                    flags
                        .iter()
                        .map(|(flag, count)| (set.clone(), flag.clone(), *count))
                })
                .collect(),
            other: window.other,
        }
    }

    /// Count the failures of one evaluation and tell those the budget admits. Nothing happens for no failure. The line
    /// names the place only: never the targeting key, an attribute or the rule document.
    pub fn note(&self, flag_set: &str, flag: &str, failures: &[RuleFailure]) {
        for failure in failures {
            self.counter.fetch_add(1, Ordering::Relaxed);
            if failure.limit {
                self.over_budget.fetch_add(1, Ordering::Relaxed);
            }
            let Some(left) = self.admit(flag_set, flag) else {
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

impl RuleFailureLog {
    /// Keep the numbers of a costly rule and tell where it is, at most one line in a second. Nothing happens without
    /// one.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_eval::{RuleCost, RuleKind};
    ///
    /// let log = RuleFailureLog::default();
    /// let cost = RuleCost {
    ///     rule_index: 0,
    ///     kind: RuleKind::JsonLogic,
    ///     steps: 20_000,
    ///     nodes: 3,
    ///     most_nodes: 3,
    /// };
    /// log.note_cost("main", "flag", Some(cost));
    /// assert_eq!(log.stats().most_steps, 20_000);
    /// ```
    pub fn note_cost(&self, flag_set: &str, flag: &str, cost: Option<RuleCost>) {
        let Some(cost) = cost else {
            return;
        };
        self.most_steps
            .fetch_max(wide(cost.steps), Ordering::Relaxed);
        self.most_nodes
            .fetch_max(wide(cost.most_nodes), Ordering::Relaxed);
        let second = self.clock.elapsed().as_secs().saturating_add(1);
        if self.costly_told.fetch_max(second, Ordering::Relaxed) < second {
            tracing::warn!(
                flag_set,
                flag,
                rule_index = cost.rule_index,
                kind = cost.kind.name(),
                steps = cost.steps,
                nodes = cost.nodes,
                "costly rule"
            );
        }
    }

    /// The numbers so far.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{RuleFailureLog, RuleStats};
    ///
    /// assert_eq!(RuleFailureLog::default().stats(), RuleStats::default());
    /// ```
    #[must_use]
    pub fn stats(&self) -> RuleStats {
        RuleStats {
            failures: self.counter.load(Ordering::Relaxed),
            over_budget: self.over_budget.load(Ordering::Relaxed),
            most_steps: self.most_steps.load(Ordering::Relaxed),
            most_nodes: self.most_nodes.load(Ordering::Relaxed),
        }
    }
}

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// Two logs are equal only when they are the same log: the budget is not part of the content of a flag set.
impl PartialEq for RuleFailureLog {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
