//! A flag made ready when it is loaded: what an evaluation answers with is converted and parsed once, so an answer
//! borrows it.

use std::ops::Deref;
use std::sync::Arc;

use semaffore_config::{Flag, ScheduledStep};
use semaffore_rules::SegmentTerm;

use crate::bucket::KeyState;
use crate::engine::{Stage, rule_requires_bucketing};
use crate::metadata::AnswerMetadata;
use crate::queries::Queries;
use crate::schedule;
use crate::written::AnswerSlot;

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
/// let flag = PreparedFlag::new_at(flags.0["f"].clone(), &queries, i128::MIN);
/// assert!(flag.variations().is_some());
/// assert!(flag.is_prepared(0));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedFlag {
    base: Arc<Stage>,
    /// The dates of the scheduled steps, in order, each once; `None` without scheduled steps.
    dates: Option<Arc<[i128]>>,
    /// The queries of this flag's rules, for the stages built later; `None` without scheduled steps.
    queries: Option<Arc<Queries>>,
    /// The place in `dates` of the date of the first of `stages`.
    first: usize,
    stages: Box<[Arc<Stage>]>,
    requires_bucketing: bool,
    /// Every `segment()` term of the flag, scheduled steps included: a request does not collect them.
    segment_terms: Option<Arc<[SegmentTerm]>>,
    /// Whether an evaluation compares a date: scheduled steps, experimentation or a progressive rollout.
    reads_date: bool,
    /// The bucketing hash state of the key the flag is served under ([`PreparedFlag::keyed`]).
    key_state: Option<KeyState>,
}

impl PreparedFlag {
    /// Make `flag` ready for evaluations at `now` (nanoseconds since the epoch) and after; `i128::MIN` is the time
    /// before every scheduled date. `queries` holds the parsed queries of its rules ([`Queries::for_flags`]).
    #[must_use]
    pub fn new_at(flag: Flag, queries: &Queries, now: i128) -> Self {
        let mut dates: Vec<i128> = dated_steps(&flag).map(|(date, _)| date).collect();
        dates.sort_unstable();
        dates.dedup();
        let metadata = AnswerMetadata::from_config(flag.metadata.as_ref());
        let own_queries = (!dates.is_empty()).then(|| Arc::new(queries.of_flag(&flag)));
        let requires_bucketing = requires_bucketing(&flag);
        let terms = queries.segment_terms(&flag);
        let segment_terms = (!terms.is_empty()).then(|| Arc::from(terms));
        let reads_date = !dates.is_empty()
            || flag.experimentation.is_some()
            || flag
                .targeting
                .iter()
                .flatten()
                .chain(&flag.default_rule)
                .any(|rule| rule.progressive_rollout.is_some());
        let dates = (!dates.is_empty()).then(|| Arc::from(dates));
        let mut prepared = Self {
            base: Arc::new(Stage::new(flag, queries, metadata, true)),
            dates,
            queries: own_queries,
            first: 0,
            stages: Box::default(),
            requires_bucketing,
            segment_terms,
            reads_date,
            key_state: None,
        };
        prepared.extend(now);
        prepared
    }

    /// The same flag with the bucketing hash state of `flag_key`, the key it is served under, made here and not for
    /// each evaluation. The answers are the same with it or without, whatever key an evaluation names.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
    /// let flag = PreparedFlag::new_at(flags["f"].clone(), &Queries::default(), i128::MIN).keyed("f");
    /// assert_eq!(flag.answer_slots(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn keyed(mut self, flag_key: &str) -> Self {
        self.key_state = Some(KeyState::new(flag_key));
        self
    }

    pub(crate) const fn key_state(&self) -> Option<&KeyState> {
        self.key_state.as_ref()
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
    /// let hash = |key: &str| PreparedFlag::new_at(flags.0[key].clone(), &Queries::default(), i128::MIN).content_hash();
    /// assert!(hash("f").is_some());
    /// assert_eq!(hash("f"), hash("g"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn content_hash(&self) -> Option<u64> {
        self.base.content_hash()
    }

    /// How many answer slots ([`crate::AnswerSlot`]) the ready stages of the flag hold. A stage has one for each
    /// different answer of its rules (a variation, by a default rule or by targeting rules of one name), at most 32;
    /// a progressive rollout has none.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1, b: 2, c: 3}, defaultRule: {variation: a}}")?.0;
    /// let flag = PreparedFlag::new_at(flags["f"].clone(), &Queries::default(), i128::MIN);
    /// assert_eq!(flag.answer_slots(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn answer_slots(&self) -> usize {
        self.slots().count()
    }

    /// The bytes of the answer texts that the flag keeps: at most two texts of [`crate::LONGEST_HELD_TEXT`] bytes for
    /// each of its [`Self::answer_slots`].
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
    /// let flag = PreparedFlag::new_at(flags["f"].clone(), &Queries::default(), i128::MIN);
    /// assert_eq!(flag.held_text_bytes(), 0);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn held_text_bytes(&self) -> usize {
        self.slots()
            .fold(0, |sum, slot| sum.saturating_add(slot.held_text_bytes()))
    }

    fn slots(&self) -> impl Iterator<Item = &AnswerSlot> {
        std::iter::once(&self.base)
            .chain(&self.stages)
            .flat_map(|stage| stage.slots())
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
    /// let flag = PreparedFlag::new_at(flags["f"].clone(), &Queries::for_flags(flags.values()), i128::MIN);
    /// assert_eq!(flag.segment_terms().len(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn segment_terms(&self) -> &[SegmentTerm] {
        self.segment_terms.as_deref().unwrap_or(&[])
    }

    /// [`Self::segment_terms`] as the allocation this flag holds, for a holder that shares it; none when there are none.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
    /// let flag = PreparedFlag::new_at(flags["f"].clone(), &Queries::for_flags(flags.values()), i128::MIN);
    /// assert!(flag.shared_segment_terms().is_none());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub const fn shared_segment_terms(&self) -> Option<&Arc<[SegmentTerm]>> {
        self.segment_terms.as_ref()
    }

    /// Whether any rule splits users.
    pub(crate) const fn requires_bucketing(&self) -> bool {
        self.requires_bucketing
    }

    /// Whether an evaluation compares its date with one of the flag.
    pub(crate) const fn reads_date(&self) -> bool {
        self.reads_date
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
        let Some(dates) = self.dates.as_deref() else {
            return (0, 0);
        };
        let due = dates.partition_point(|date| *date <= now);
        (
            due.saturating_sub(1),
            dates.len().min(due.saturating_add(AHEAD)),
        )
    }

    /// Build the stages of the window that are not held, each from the one before.
    fn extend(&mut self, now: i128) {
        let (Some(dates), Some(queries)) = (self.dates.as_deref(), self.queries.as_deref()) else {
            return;
        };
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
            |last| (held, last.flag.clone()),
        );
        let mut stages: Vec<Arc<Stage>> = self
            .stages
            .iter()
            .skip(first.saturating_sub(self.first))
            .map(Arc::clone)
            .collect();
        let Some(&start) = dates.get(from) else {
            return;
        };
        let mut steps: Vec<(i128, &ScheduledStep)> = dated_steps(&self.base.flag)
            .filter(|(date, _)| *date >= start)
            .collect();
        steps.sort_by_key(|(date, _)| *date);
        let mut steps = steps.into_iter().peekable();
        for (at, date) in dates.iter().enumerate().take(end).skip(from) {
            while let Some((_, step)) = steps.next_if(|(due, _)| due <= date) {
                schedule::apply_step(&mut current, step);
            }
            if at >= first {
                stages.push(Arc::new(Stage::new(
                    current.clone(),
                    queries,
                    self.base.metadata.clone(),
                    true,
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
        let Some(dates) = self.dates.as_deref() else {
            return Some(&self.base);
        };
        let due = dates.partition_point(|date| *date <= now);
        let Some(current) = due.checked_sub(1) else {
            return Some(&self.base);
        };
        let held = current.checked_sub(self.first)?;
        self.stages.get(held).map(Arc::as_ref)
    }

    /// The stage of one evaluation whose date has none ready: the due steps are applied now.
    pub(crate) fn stepped(&self, now: i128) -> Stage {
        let flag =
            schedule::with_due_steps(self.flag(), now).unwrap_or_else(|| self.flag().clone());
        let empty = Queries::default();
        let queries = self.queries.as_deref().unwrap_or(&empty);
        Stage::new(flag, queries, self.base.metadata.clone(), false)
    }

    pub(crate) fn metadata(&self) -> &AnswerMetadata {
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
