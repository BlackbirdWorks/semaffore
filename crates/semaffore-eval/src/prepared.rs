//! A flag made ready when it is loaded: what an evaluation answers with is converted and parsed once, so an answer
//! borrows it.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;

use semaffore_config::{Flag, Rule};
use semaffore_rules::Query;
use serde_json::{Map, Value};

use crate::engine::rule_requires_bucketing;
use crate::queries::Queries;
use crate::schedule;

/// The flag as it serves between two dates of its scheduled steps.
#[derive(Debug, Clone, PartialEq)]
pub struct Stage {
    pub flag: Flag,
    /// The parsed query of each targeting rule, by the place of the rule.
    queries: Box<[Option<Arc<Query>>]>,
    /// The variation values that have a JSON form.
    variations: BTreeMap<String, Value>,
    metadata: Map<String, Value>,
    /// [`Stage::metadata`] with `evaluatedRuleName`, by the place of each targeting rule that has a name.
    named: Box<[Option<Map<String, Value>>]>,
}

impl Stage {
    fn new(flag: Flag, queries: &Queries) -> Self {
        let rules = flag.targeting.as_deref().unwrap_or(&[]);
        let metadata: Map<String, Value> = flag
            .metadata
            .iter()
            .flatten()
            .filter_map(|(name, value)| Some((name.clone(), serde_json::to_value(value).ok()?)))
            .collect();
        let parsed = |rule: &Rule| rule.query.as_deref().and_then(|text| queries.shared(text));
        let named = |rule: &Rule| {
            let name = rule.name.as_deref().filter(|n| !n.is_empty())?;
            let mut with_name = metadata.clone();
            with_name.insert(
                "evaluatedRuleName".to_owned(),
                Value::String(name.to_owned()),
            );
            Some(with_name)
        };
        Self {
            queries: rules.iter().map(parsed).collect(),
            named: rules.iter().map(named).collect(),
            variations: flag
                .variations()
                .into_iter()
                .flat_map(semaffore_config::Variations::iter)
                .filter_map(|(name, value)| {
                    Some((name.to_owned(), serde_json::to_value(value).ok()?))
                })
                .collect(),
            metadata,
            flag,
        }
    }

    /// The parsed query of the targeting rule at `rule_index`.
    #[must_use]
    pub fn query(&self, rule_index: usize) -> Option<&Query> {
        self.queries.get(rule_index)?.as_deref()
    }

    /// The value of a variation.
    #[must_use]
    pub fn value(&self, variation: &str) -> Option<&Value> {
        self.variations.get(variation)
    }

    /// The metadata of an answer given by the targeting rule at `rule_index`, or by no rule.
    pub fn metadata(&self, rule_index: Option<usize>) -> &Map<String, Value> {
        rule_index
            .and_then(|at| self.named.get(at))
            .and_then(Option::as_ref)
            .unwrap_or(&self.metadata)
    }
}

/// A flag ready to be evaluated. It reads as the [`Flag`] it was made from.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{PreparedFlag, Queries};
///
/// let flags = Flags::from_yaml("f: {variations: {a: 1}, defaultRule: {variation: a}}")?;
/// let queries = Queries::for_flags(flags.0.values());
/// let flag = PreparedFlag::new(flags.0["f"].clone(), &queries);
/// assert!(flag.variations().is_some());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedFlag {
    base: Stage,
    /// From each date of a scheduled step on, the flag with the steps due by then; in the order of the dates.
    scheduled: Box<[(i128, Stage)]>,
    requires_bucketing: bool,
}

impl PreparedFlag {
    /// Make `flag` ready. `queries` holds the parsed queries of its rules ([`Queries::for_flags`]).
    #[must_use]
    pub fn new(flag: Flag, queries: &Queries) -> Self {
        let mut dates: Vec<i128> = flag
            .scheduled_rollout
            .iter()
            .flatten()
            .filter_map(|step| step.date.map(semaffore_config::UtcTime::unix_nanos))
            .collect();
        dates.sort_unstable();
        dates.dedup();
        let scheduled = dates
            .into_iter()
            .filter_map(|date| {
                let stepped = schedule::with_due_steps(&flag, date)?;
                Some((date, Stage::new(stepped, queries)))
            })
            .collect();
        Self {
            requires_bucketing: requires_bucketing(&flag),
            scheduled,
            base: Stage::new(flag, queries),
        }
    }

    /// The flag as it was loaded.
    #[must_use]
    pub const fn flag(&self) -> &Flag {
        &self.base.flag
    }

    /// Whether any rule splits users.
    #[must_use]
    pub const fn requires_bucketing(&self) -> bool {
        self.requires_bucketing
    }

    /// The flag after the scheduled steps that are due at `now`.
    #[must_use]
    pub fn at(&self, now: i128) -> &Stage {
        let due = self.scheduled.partition_point(|(date, _)| *date <= now);
        due.checked_sub(1)
            .and_then(|at| self.scheduled.get(at))
            .map_or(&self.base, |(_, stage)| stage)
    }
}

impl Deref for PreparedFlag {
    type Target = Flag;

    fn deref(&self) -> &Flag {
        self.flag()
    }
}

fn requires_bucketing(flag: &Flag) -> bool {
    flag.default_rule
        .as_ref()
        .is_some_and(rule_requires_bucketing)
        || flag.targeting.iter().flatten().any(rule_requires_bucketing)
        || flag.scheduled_rollout.iter().flatten().any(|step| {
            step.default_rule
                .as_ref()
                .is_some_and(rule_requires_bucketing)
                || step.targeting.iter().flatten().any(rule_requires_bucketing)
        })
}
