//! Telling the rules that could not be evaluated (semaphore `evaluateJSONLogicQuery`: an error is logged at error
//! level and the rule does not match).
//!
//! A request that fails a rule would log on every call, so the line is told once for each flag and rule until the flag
//! set is loaded again: a flag set owns one [`RuleFailureLog`], built with it, with one mark per rule in one array. The
//! request path reads nothing here when no rule failed; when one did, one atomic swap decides whether the line is told. The counter
//! is shared by every flag set and every load, and counts every failure.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use semaffore_config::Flag;
use semaffore_eval::RuleFailure;

/// The rules of a flag set that were already told about, and the counter of all failures.
#[derive(Debug, Default)]
pub struct RuleFailureLog {
    // the places in `told` of the rules of each flag that has rules
    places: BTreeMap<String, Range<usize>>,
    told: Box<[AtomicBool]>,
    counter: Arc<AtomicU64>,
}

impl RuleFailureLog {
    /// A log with nothing told yet, one flag for each rule the flags can have (their targeting, and that of their
    /// scheduled steps), counting into `counter`.
    #[must_use]
    pub fn new<'a>(
        flags: impl IntoIterator<Item = (&'a String, &'a Flag)>,
        counter: Arc<AtomicU64>,
    ) -> Self {
        let mut total = 0_usize;
        let places = flags
            .into_iter()
            .filter_map(|(key, flag)| {
                let steps = flag
                    .scheduled_rollout
                    .iter()
                    .flatten()
                    .map(|step| step.targeting.as_ref().map_or(0, Vec::len));
                let rules = flag
                    .targeting
                    .as_ref()
                    .map_or(0, Vec::len)
                    .saturating_add(steps.sum());
                // a flag without rules cannot fail one: no entry, no copy of its key
                (rules > 0).then(|| {
                    let first = total;
                    total = total.saturating_add(rules);
                    (key.clone(), first..total)
                })
            })
            .collect();
        let told = (0..total).map(|_| AtomicBool::new(false)).collect();
        Self {
            places,
            told,
            counter,
        }
    }

    /// The counter of failures, shared by every flag set.
    #[must_use]
    pub const fn counter(&self) -> &Arc<AtomicU64> {
        &self.counter
    }

    /// Count the failures of one evaluation and tell the ones not told yet. Nothing happens for no failure. The line
    /// names the place only: never the targeting key, an attribute or the rule document.
    pub fn note(&self, flag_set: &str, flag: &str, failures: &[RuleFailure]) {
        for failure in failures {
            self.counter.fetch_add(1, Ordering::Relaxed);
            let first = self
                .places
                .get(flag)
                .and_then(|places| self.told.get(places.clone()))
                .and_then(|rules| rules.get(failure.rule_index))
                .is_none_or(|told| !told.swap(true, Ordering::AcqRel));
            if !first {
                continue;
            }
            if failure.limit {
                tracing::error!(
                    flag_set,
                    flag,
                    rule_index = failure.rule_index,
                    "the jsonlogic query needs more work or memory than the limit allows: it does not match (told once until the flag set is loaded again)"
                );
            } else {
                tracing::error!(
                    flag_set,
                    flag,
                    rule_index = failure.rule_index,
                    "error while evaluating the jsonlogic query: it does not match (told once until the flag set is loaded again)"
                );
            }
        }
    }
}

/// Two logs are equal only when they are the same log: what was told is not part of the content of a flag set.
impl PartialEq for RuleFailureLog {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
