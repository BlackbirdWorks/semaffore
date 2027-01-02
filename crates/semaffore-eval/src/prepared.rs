//! A flag made ready when it is loaded: what an evaluation answers with is converted and parsed once, so an answer
//! borrows it.

use std::ops::Deref;
use std::sync::Arc;

use semaffore_config::{Flag, ScheduledStep};
use semaffore_rules::SegmentTerm;

use crate::engine::{Stage, rule_requires_bucketing};
use crate::metadata::AnswerMetadata;
use crate::queries::Queries;
use crate::schedule;
use crate::written::{AnswerSlot, HeldBudget};

/// How many scheduled dates after the current one have their flag ready. With the current one a [`PreparedFlag`] holds
/// its flag at most five times (as loaded and four stages), whatever the number of steps. The dates of a rollout are
/// far apart compared with the interval of the source passes, which prepare the next ones
/// ([`PreparedFlag::advanced`]).
const AHEAD: usize = 3;

/// Scheduled-rollout state, boxed so unscheduled flags avoid 40 bytes inline.
#[derive(Debug, Clone, PartialEq)]
struct ScheduleState {
    /// The dates of the scheduled steps, in order, each once.
    dates: Arc<[i128]>,
    /// The queries of this flag's rules, for the stages built later.
    queries: Arc<Queries>,
    /// The place in `dates` of the date of the first of `stages`.
    first: usize,
    stages: Box<[Arc<Stage>]>,
}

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
#[derive(Debug, Clone)]
pub struct PreparedFlag {
    base: Arc<Stage>,
    schedule: Option<Box<ScheduleState>>,
    requires_bucketing: bool,
    /// Every `segment()` term of the flag, scheduled steps included: a request does not collect them.
    segment_terms: Option<Arc<[SegmentTerm]>>,
    /// Whether an evaluation compares a date: scheduled steps, experimentation or a progressive rollout.
    reads_date: bool,
    /// Precomputed 32-bit FNV-1a prefix of the flag key for percentage and progressive rollouts.
    flag_key_hash: Option<u32>,
    /// Shared budget capping memory held by cached answers across the flag's stages.
    budget: Option<Arc<HeldBudget>>,
    /// Top-level context attributes read by this flag, or `None` when any attribute (or date) may be read.
    needed_attributes: Option<Box<[Box<str>]>>,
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
        let schedule = (!dates.is_empty()).then(|| {
            Box::new(ScheduleState {
                dates: Arc::from(dates),
                queries: Arc::new(queries.of_flag(&flag)),
                first: 0,
                stages: Box::default(),
            })
        });
        let needed_attributes = needed_attributes_of(&flag, queries, reads_date);
        let mut prepared = Self {
            base: Arc::new(Stage::new(flag, queries, metadata, true)),
            schedule,
            requires_bucketing,
            segment_terms,
            reads_date,
            flag_key_hash: None,
            budget: None,
            needed_attributes,
        };
        prepared.extend(now);
        prepared
    }

    /// Record the precomputed FNV-1a prefix of `flag_key` so rollouts skip rehashing the flag key per request.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
    /// let queries = Queries::for_flags(flags.0.values());
    /// let flag = PreparedFlag::new_at(flags.0["f"].clone(), &queries, i128::MIN).with_flag_key("f");
    /// assert!(flag.variations().is_some());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn with_flag_key(mut self, flag_key: &str) -> Self {
        self.flag_key_hash = Some(crate::bucket::fnv1a_prefix(flag_key));
        self
    }

    /// Attach a shared [`HeldBudget`] to every answer slot of this flag and future scheduled stages.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_config::Flags;
    /// use semaffore_eval::{HeldBudget, PreparedFlag, Queries};
    ///
    /// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
    /// let queries = Queries::for_flags(flags.0.values());
    /// let budget = Arc::new(HeldBudget::default());
    /// let flag = PreparedFlag::new_at(flags.0["f"].clone(), &queries, i128::MIN).with_budget(&budget);
    /// assert_eq!(flag.held_text_bytes(), 0);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn with_budget(mut self, budget: &Arc<HeldBudget>) -> Self {
        self.budget = Some(Arc::clone(budget));
        Arc::make_mut(&mut self.base).set_budget(budget);
        if let Some(schedule) = self.schedule.as_deref_mut() {
            for stage in &mut schedule.stages {
                Arc::make_mut(stage).set_budget(budget);
            }
        }
        self
    }

    pub(crate) const fn flag_key_hash(&self) -> Option<u32> {
        self.flag_key_hash
    }

    /// Top-level context attributes read by this flag's rules and bucketing key, or `None` when arbitrary attributes
    /// (JSON Logic) or context dates may be read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    /// use semaffore_eval::{PreparedFlag, Queries};
    ///
    /// let flags = Flags::from_yaml_noting(
    ///     r#"f: {variations: {a: 1}, targeting: [{query: 'plan eq "pro"', variation: a}], defaultRule: {variation: a}}"#,
    /// )?.0;
    /// let queries = Queries::for_flags(flags.0.values());
    /// let flag = PreparedFlag::new_at(flags.0["f"].clone(), &queries, i128::MIN);
    /// assert_eq!(flag.needed_attributes().map(<[Box<str>]>::len), Some(1));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn needed_attributes(&self) -> Option<&[Box<str>]> {
        self.needed_attributes.as_deref()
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
        let extra = self
            .schedule
            .as_deref()
            .into_iter()
            .flat_map(|schedule| schedule.stages.iter());
        std::iter::once(&self.base)
            .chain(extra)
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
        let Some(schedule) = self.schedule.as_deref() else {
            return false;
        };
        schedule_window(&schedule.dates, now).1
            > schedule.first.saturating_add(schedule.stages.len())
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

    /// Build the stages of the window that are not held, each from the one before.
    fn extend(&mut self, now: i128) {
        let Some(schedule) = self.schedule.as_deref_mut() else {
            return;
        };
        let (first, end) = schedule_window(&schedule.dates, now);
        let held = schedule.first.saturating_add(schedule.stages.len());
        if end <= held {
            return;
        }
        // from the last stage held, or from the flag as loaded without the list of its steps
        let (from, mut current) = schedule.stages.last().map_or_else(
            || {
                let mut loaded = self.base.flag.clone();
                loaded.scheduled_rollout = None;
                (0, loaded)
            },
            |last| (held, last.flag.clone()),
        );
        let mut stages: Vec<Arc<Stage>> = schedule
            .stages
            .iter()
            .skip(first.saturating_sub(schedule.first))
            .map(Arc::clone)
            .collect();
        let Some(&start) = schedule.dates.get(from) else {
            return;
        };
        let mut steps: Vec<(i128, &ScheduledStep)> = dated_steps(&self.base.flag)
            .filter(|(date, _)| *date >= start)
            .collect();
        steps.sort_by_key(|(date, _)| *date);
        let mut steps = steps.into_iter().peekable();
        for (at, date) in schedule.dates.iter().enumerate().take(end).skip(from) {
            while let Some((_, step)) = steps.next_if(|(due, _)| due <= date) {
                schedule::apply_step(&mut current, step);
            }
            if at >= first {
                let mut stage = Stage::new(
                    current.clone(),
                    &schedule.queries,
                    self.base.metadata.clone(),
                    true,
                );
                if let Some(budget) = &self.budget {
                    stage.set_budget(budget);
                }
                stages.push(Arc::new(stage));
            }
        }
        schedule.first = first;
        schedule.stages = stages.into_boxed_slice();
    }

    /// The flag as loaded, before any scheduled step.
    pub(crate) fn loaded(&self) -> &Stage {
        &self.base
    }

    /// The ready flag after the scheduled steps that are due at `now`; `None` when that stage is not held.
    pub(crate) fn at(&self, now: i128) -> Option<&Stage> {
        let Some(schedule) = self.schedule.as_deref() else {
            return Some(&self.base);
        };
        let due = schedule.dates.partition_point(|date| *date <= now);
        let Some(current) = due.checked_sub(1) else {
            return Some(&self.base);
        };
        let held = current.checked_sub(schedule.first)?;
        schedule.stages.get(held).map(Arc::as_ref)
    }

    /// The stage of one evaluation whose date has none ready: the due steps are applied now.
    pub(crate) fn stepped(&self, now: i128) -> Stage {
        let flag =
            schedule::with_due_steps(self.flag(), now).unwrap_or_else(|| self.flag().clone());
        let empty = Queries::default();
        let queries = self
            .schedule
            .as_deref()
            .map_or(&empty, |schedule| schedule.queries.as_ref());
        Stage::new(flag, queries, self.base.metadata.clone(), false)
    }

    pub(crate) fn metadata(&self) -> &AnswerMetadata {
        &self.base.metadata
    }
}

impl PartialEq for PreparedFlag {
    fn eq(&self, other: &Self) -> bool {
        self.base == other.base
            && self.schedule == other.schedule
            && self.requires_bucketing == other.requires_bucketing
            && self.segment_terms == other.segment_terms
            && self.reads_date == other.reads_date
            && self.flag_key_hash == other.flag_key_hash
            && self.needed_attributes == other.needed_attributes
    }
}

impl Deref for PreparedFlag {
    type Target = Flag;

    fn deref(&self) -> &Flag {
        self.flag()
    }
}

/// Top-level context attributes needed to evaluate `flag`, or `None` if arbitrary attributes or dates are read.
fn needed_attributes_of(
    flag: &Flag,
    queries: &Queries,
    reads_date: bool,
) -> Option<Box<[Box<str>]>> {
    if reads_date {
        return None;
    }
    let mut needed: Vec<Box<str>> = Vec::new();
    let mut push_unique = |name: &str| {
        if !needed.iter().any(|existing| existing.as_ref() == name) {
            needed.push(name.into());
        }
    };
    if let Some(path) = flag.bucketing_key.as_deref().filter(|p| !p.is_empty())
        && let Some(first) = path.split('.').next()
    {
        push_unique(first);
    }
    for rule in flag.targeting.iter().flatten() {
        let Some(text) = rule.query.as_deref().filter(|q| !q.trim().is_empty()) else {
            continue;
        };
        let Some(query) = queries.get(text) else {
            continue;
        };
        let names = query.needed_attributes()?;
        for name in names {
            push_unique(name);
        }
    }
    Some(needed.into_boxed_slice())
}

fn schedule_window(dates: &[i128], now: i128) -> (usize, usize) {
    let due = dates.partition_point(|date| *date <= now);
    (
        due.saturating_sub(1),
        dates.len().min(due.saturating_add(AHEAD)),
    )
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
