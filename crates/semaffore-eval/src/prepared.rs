//! A flag made ready when it is loaded: what an evaluation answers with is converted and parsed once, so an answer
//! borrows it.

use std::hash::Hasher as _;
use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use fnv::FnvHasher;
use semaffore_config::{Flag, ScheduledStep, gojson};
use semaffore_rules::SegmentTerm;
use serde_json::{Map, Value};

use crate::engine::{Stage, Values, json_values, rule_requires_bucketing};
use crate::queries::Queries;
use crate::schedule;

/// How many scheduled dates after the current one have their flag ready. With the current one a [`PreparedFlag`] holds
/// its flag at most five times (as loaded and four stages), whatever the number of steps. The dates of a rollout are
/// far apart compared with the interval of the source passes, which prepare the next ones
/// ([`PreparedFlag::advanced`]).
const AHEAD: usize = 3;

/// A flag ready to be evaluated. It reads as the [`Flag`] it was made from.
///
/// A flag with scheduled steps has the stages of its current date and of the next few ready. A date outside of them is
/// still answered: its steps are applied for that evaluation.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{PreparedFlag, Queries};
///
/// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// let queries = Queries::for_flags(flags.0.values());
/// let flag = PreparedFlag::new(flags.0["f"].clone(), &queries);
/// assert!(flag.variations().is_some());
/// assert_eq!(flag.prepared_stages(), 0);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedFlag {
    base: Arc<Stage>,
    /// The dates of the scheduled steps, in order, each once.
    dates: Arc<[i128]>,
    /// The queries of this flag's rules, for the stages built later; empty without scheduled steps.
    queries: Arc<Queries>,
    /// The place in `dates` of the date of the first of `stages`.
    first: usize,
    stages: Box<[Arc<Stage>]>,
    steps_applied: usize,
    requires_bucketing: bool,
    /// Every `segment()` term of the flag, scheduled steps included: a request does not collect them.
    segment_terms: Arc<[SegmentTerm]>,
    /// Whether an evaluation compares a date: scheduled steps, experimentation or a progressive rollout.
    reads_date: bool,
    /// Shared with the forms of the flag that hold later stages.
    content_hash: ContentHash,
}

/// Made by the first call that asks for it, from the flag as loaded, so it says nothing that the flag does not.
#[derive(Debug, Clone, Default)]
struct ContentHash(Arc<OnceLock<Option<u64>>>);

impl PartialEq for ContentHash {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl PreparedFlag {
    /// Make `flag` ready from its first scheduled date on. `queries` holds the parsed queries of its rules
    /// ([`Queries::for_flags`]).
    #[must_use]
    pub fn new(flag: Flag, queries: &Queries) -> Self {
        Self::new_at(flag, queries, i128::MIN)
    }

    /// Make `flag` ready for evaluations at `now` (nanoseconds since the epoch) and after.
    #[must_use]
    pub fn new_at(flag: Flag, queries: &Queries, now: i128) -> Self {
        let mut dates: Vec<i128> = dated_steps(&flag).map(|(date, _)| date).collect();
        dates.sort_unstable();
        dates.dedup();
        let metadata: Map<String, Value> = flag
            .metadata
            .iter()
            .flat_map(semaffore_config::Metadata::iter)
            .filter_map(|(name, value)| Some((name.clone(), serde_json::to_value(value).ok()?)))
            .collect();
        let own_queries = if dates.is_empty() {
            Queries::default()
        } else {
            queries.of_flag(&flag)
        };
        let requires_bucketing = requires_bucketing(&flag);
        let values = json_values(&flag);
        let segment_terms = queries.segment_terms(&flag).into();
        let reads_date = !dates.is_empty()
            || flag.experimentation.is_some()
            || flag
                .targeting
                .iter()
                .flatten()
                .chain(&flag.default_rule)
                .any(|rule| rule.progressive_rollout.is_some());
        let mut prepared = Self {
            base: Arc::new(Stage::new(
                Arc::new(flag),
                queries,
                Arc::new(metadata),
                values,
            )),
            dates: dates.into(),
            queries: Arc::new(own_queries),
            first: 0,
            stages: Box::default(),
            steps_applied: 0,
            requires_bucketing,
            segment_terms,
            reads_date,
            content_hash: ContentHash::default(),
        };
        prepared.extend(now);
        prepared
    }

    /// The flag as it was loaded.
    #[must_use]
    pub fn flag(&self) -> &Flag {
        &self.base.flag
    }

    /// The 64-bit FNV-1a hash of the JSON of the flag as it was loaded (semaphore `contentHash`), the same on every
    /// relay that serves the flag, whatever the text of its file. None for a flag that JSON cannot carry. It is made
    /// once, by the first call.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = Flags::from_yaml_noting("f: {disable: true, version: a}\ng: {version: a, disable: true} # g")?.0;
    /// let hash = |key: &str| PreparedFlag::new(flags.0[key].clone(), &Queries::default()).content_hash();
    /// assert!(hash("f").is_some());
    /// assert_eq!(hash("f"), hash("g"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn content_hash(&self) -> Option<u64> {
        *self.content_hash.0.get_or_init(|| {
            let text = gojson::to_vec(self.flag()).ok()?;
            let mut hasher = FnvHasher::default();
            hasher.write(&text);
            Some(hasher.finish())
        })
    }

    /// The `segment()` terms of the flag, without repeats.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = semaffore_testhelpers::flags(
    ///     r#"f: {variations: {a: 1}, targeting: [{query: 'user in segment("s")', variation: a}], defaultRule: {variation: a}}"#,
    /// )?.0;
    /// let flag = PreparedFlag::new(flags["f"].clone(), &Queries::for_flags(flags.values()));
    /// assert_eq!(flag.segment_terms().len(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn segment_terms(&self) -> &[SegmentTerm] {
        &self.segment_terms
    }

    /// Whether any rule splits users.
    pub(crate) const fn requires_bucketing(&self) -> bool {
        self.requires_bucketing
    }

    /// Whether an evaluation compares its date with one of the flag.
    pub(crate) const fn reads_date(&self) -> bool {
        self.reads_date
    }

    /// How many stages of scheduled dates are held.
    #[must_use]
    pub const fn prepared_stages(&self) -> usize {
        self.stages.len()
    }

    /// How many scheduled steps were applied to build the stages.
    #[must_use]
    pub const fn steps_applied(&self) -> usize {
        self.steps_applied
    }

    /// Whether an evaluation at `now` borrows a ready stage, or applies the steps itself.
    #[must_use]
    pub fn is_prepared(&self, now: i128) -> bool {
        self.at(now).is_some()
    }

    /// Whether a scheduled date within reach of `now` has no ready stage yet: [`Self::advanced`] adds it.
    #[must_use]
    pub fn is_behind(&self, now: i128) -> bool {
        self.window(now).1 > self.first.saturating_add(self.stages.len())
    }

    /// The same flag with the stages of the dates that follow `now` ready; `None` when there is nothing to add.
    #[must_use]
    pub fn advanced(&self, now: i128) -> Option<Self> {
        if !self.is_behind(now) {
            return None;
        }
        let mut next = self.clone();
        next.extend(now);
        Some(next)
    }

    /// The places in `dates` that are to be ready at `now`: the current date and [`AHEAD`] after it.
    fn window(&self, now: i128) -> (usize, usize) {
        let due = self.dates.partition_point(|date| *date <= now);
        (
            due.saturating_sub(1),
            self.dates.len().min(due.saturating_add(AHEAD)),
        )
    }

    /// Build the stages of the window that are not held, each from the one before.
    fn extend(&mut self, now: i128) {
        let (first, end) = self.window(now);
        let held = self.first.saturating_add(self.stages.len());
        if end <= held {
            return;
        }
        // from the last stage held, or from the flag as loaded without the list of its steps
        let (from, mut current) = self.stages.last().map_or_else(
            || {
                let mut loaded = self.flag().clone();
                loaded.scheduled_rollout = None;
                (0, loaded)
            },
            |last| (held, Flag::clone(&last.flag)),
        );
        let mut stages: Vec<Arc<Stage>> = self
            .stages
            .iter()
            .skip(first.saturating_sub(self.first))
            .map(Arc::clone)
            .collect();
        let Some(&start) = self.dates.get(from) else {
            return;
        };
        let mut steps: Vec<(i128, &ScheduledStep)> = dated_steps(&self.base.flag)
            .filter(|(date, _)| *date >= start)
            .collect();
        steps.sort_by_key(|(date, _)| *date);
        let mut steps = steps.into_iter().peekable();
        for (at, date) in self.dates.iter().enumerate().take(end).skip(from) {
            while let Some((_, step)) = steps.next_if(|(due, _)| due <= date) {
                schedule::apply_step(&mut current, step);
                self.steps_applied = self.steps_applied.saturating_add(1);
            }
            if at >= first {
                stages.push(Arc::new(Stage::new(
                    Arc::new(current.clone()),
                    &self.queries,
                    Arc::clone(&self.base.metadata),
                    json_values(&current),
                )));
            }
        }
        self.first = first;
        self.stages = stages.into_boxed_slice();
    }

    /// The flag as loaded, before any scheduled step.
    pub(crate) fn loaded(&self) -> &Stage {
        &self.base
    }

    /// The ready flag after the scheduled steps that are due at `now`; `None` when that stage is not held.
    pub(crate) fn at(&self, now: i128) -> Option<&Stage> {
        let due = self.dates.partition_point(|date| *date <= now);
        let Some(current) = due.checked_sub(1) else {
            return Some(&self.base);
        };
        let held = current.checked_sub(self.first)?;
        self.stages.get(held).map(Arc::as_ref)
    }

    /// The stage of one evaluation whose date has none ready: the due steps are applied now.
    pub(crate) fn stepped(&self, now: i128) -> Stage {
        let flag = schedule::with_due_steps(self.flag(), now)
            .map_or_else(|| Arc::clone(&self.base.flag), Arc::new);
        Stage::new(
            flag,
            &self.queries,
            Arc::clone(&self.base.metadata),
            Values::OnDemand,
        )
    }

    pub(crate) fn metadata(&self) -> &Map<String, Value> {
        &self.base.metadata
    }
}

impl Deref for PreparedFlag {
    type Target = Flag;

    fn deref(&self) -> &Flag {
        self.flag()
    }
}

fn dated_steps(flag: &Flag) -> impl Iterator<Item = (i128, &ScheduledStep)> {
    flag.scheduled_rollout
        .iter()
        .flatten()
        .filter_map(|step| Some((step.date?.unix_nanos(), step)))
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
