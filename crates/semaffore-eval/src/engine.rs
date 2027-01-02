//! Evaluation of a flag (port of `InternalFlag.Value`, `selectVariation` and `Rule.evaluateWith`).

use jiff::Timestamp;
use semaffore_config::{Flag, Rule};
use semaffore_rules::ast::Node;
use semaffore_rules::jsonlogic::{MAX_JSONLOGIC_NODES, MAX_STEPS};
use semaffore_rules::{EvalContext, Evaluated, Folds, Query, SegmentLookup, SegmentStatus};
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::hash::Hasher as _;
use std::io;
use std::num::{NonZeroU8, NonZeroU16};
use std::sync::{Arc, OnceLock};

use fnv::FnvHasher;
use semaffore_config::gojson;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use semaffore_rules::num::int_to_float;

use crate::bucket::{MULTIPLIER, PercentagePlan, fnv1a_prefix, hash_from, trunc_u32};
use crate::metadata::AnswerMetadata;
use crate::prepared::PreparedFlag;
use crate::queries::Queries;
use crate::written::{AnswerSlot, HeldBudget};

/// The variation name of an answer that serves the default value of the caller.
pub const SDK_DEFAULT: &str = "SdkDefault";

/// The source of time: the engine never reads the wall clock.
pub trait Clock {
    /// The current instant, UTC.
    fn now(&self) -> Timestamp;
}

/// The evaluation context.
#[derive(Debug, Clone, Default)]
pub struct Context {
    /// Targeting key.
    pub key: String,
    /// Anonymous flag.
    pub anonymous: bool,
    /// Custom attributes; `semaphore.currentDateTime` (or the legacy `gofeatureflag`) sets the date of the evaluation.
    pub attributes: Map<String, Value>,
    /// The operator's `contextEnrichment`, shared by every request: a name it holds wins over the attributes.
    pub enrichment: Arc<Map<String, Value>>,
}

impl Context {
    /// The value of the attribute `name`: that of the enrichment when it holds the name, else that of the request.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_eval::Context;
    /// use serde_json::{Map, Value};
    ///
    /// let ctx = Context {
    ///     attributes: Map::from_iter([("plan".to_owned(), Value::from("free"))]),
    ///     enrichment: Arc::new(Map::from_iter([("plan".to_owned(), Value::from("paid"))])),
    ///     ..Context::default()
    /// };
    /// assert_eq!(ctx.attribute("plan"), Some(&Value::from("paid")));
    /// ```
    #[must_use]
    pub fn attribute(&self, name: &str) -> Option<&Value> {
        self.enrichment
            .get(name)
            .or_else(|| self.attributes.get(name))
    }

    /// The context as a query reads it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::Context;
    ///
    /// let ctx = Context {
    ///     key: "u1".to_owned(),
    ///     anonymous: true,
    ///     ..Context::default()
    /// };
    /// assert!(ctx.eval_context().anonymous);
    /// ```
    #[must_use]
    pub fn eval_context(&self) -> EvalContext<'_> {
        let base = EvalContext::new(&self.attributes, &self.key, self.anonymous);
        if self.enrichment.is_empty() {
            base
        } else {
            base.with_enrichment(&self.enrichment)
        }
    }

    /// Every attribute an evaluation can read, as one map in the order of the names: what stands for the context where
    /// two requests are compared.
    #[must_use]
    pub const fn merged_attributes(&self) -> Merged<'_> {
        Merged(self)
    }
}

/// The attributes of a [`Context`] with its enrichment laid over them ([`Context::merged_attributes`]). It serialises as
/// the one map that holds both.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_eval::Context;
/// use serde_json::{Map, Value};
///
/// let ctx = Context {
///     attributes: Map::from_iter([("plan".to_owned(), Value::from("free"))]),
///     enrichment: Arc::new(Map::from_iter([("plan".to_owned(), Value::from("paid"))])),
///     ..Context::default()
/// };
/// assert_eq!(serde_json::to_string(&ctx.merged_attributes())?, r#"{"plan":"paid"}"#);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Merged<'a>(&'a Context);

impl Serialize for Merged<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Context {
            attributes,
            enrichment,
            ..
        } = self.0;
        if enrichment.is_empty() {
            return attributes.serialize(serializer);
        }
        let mut merged: BTreeMap<&String, &Value> = attributes.iter().collect();
        merged.extend(enrichment.iter());
        merged.serialize(serializer)
    }
}

/// Why the answer is what it is (OFREP vocabulary of semaphore's engine).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// A rule matched.
    TargetingMatch,
    /// A rule with a split matched.
    TargetingMatchSplit,
    /// The default rule split users.
    Split,
    /// The flag is disabled or outside its experimentation window.
    Disabled,
    /// The default rule of a flag that has rules.
    Default,
    /// No dynamic evaluation.
    Static,
    /// An error: see the code.
    Error,
}

impl Reason {
    /// The text semaphore's engine uses.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TargetingMatch => "TARGETING_MATCH",
            Self::TargetingMatchSplit => "TARGETING_MATCH_SPLIT",
            Self::Split => "SPLIT",
            Self::Disabled => "DISABLED",
            Self::Default => "DEFAULT",
            Self::Static => "STATIC",
            Self::Error => "ERROR",
        }
    }
}

/// The error codes of an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    /// `TARGETING_KEY_MISSING`
    TargetingKeyMissing,
    /// `FLAG_CONFIG`: the flag is misconfigured.
    FlagConfig,
    /// `GENERAL`
    General,
}

impl ErrorCode {
    /// Whether the same inputs give this failure again. A bulk answer with a failure for which they do not (a time
    /// limit, a fault of the process) carries no tag. A new code has to choose.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(semaffore_eval::ErrorCode::General.follows_from_inputs());
    /// ```
    #[must_use]
    pub const fn follows_from_inputs(self) -> bool {
        match self {
            Self::TargetingKeyMissing | Self::FlagConfig | Self::General => true,
        }
    }

    /// The text semaphore uses.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TargetingKeyMissing => "TARGETING_KEY_MISSING",
            Self::FlagConfig => "FLAG_CONFIG",
            Self::General => "GENERAL",
        }
    }
}

/// Why a flag has no key to bucket with. Both are [`ErrorCode::TargetingKeyMissing`]; semaphore words the second as a
/// text of its own.
///
/// # Examples
///
/// ```
/// use semaffore_eval::NoKey;
///
/// assert_ne!(NoKey::Missing, NoKey::EmptyValue);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoKey {
    /// The targeting key is empty, or the attribute of the `bucketingKey` is not there or not a text.
    Missing,
    /// The attribute of the `bucketingKey` is an empty text.
    EmptyValue,
}

/// A rule that could not be evaluated: it did not match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleFailure {
    /// Position of the rule in the targeting of the flag.
    pub rule_index: usize,
    /// The rule needed more work or memory than the limit allows (the relay's own limit), not a failure the Go library has.
    pub limit: bool,
}

/// Steps of one rule evaluation from which it is told as costly: a tenth of [`MAX_STEPS`].
pub const COSTLY_STEPS: usize = MAX_STEPS / 10;

/// Nodes of a compiled JSON Logic rule from which it is told as costly: a tenth of [`MAX_JSONLOGIC_NODES`].
pub const COSTLY_NODES: usize = MAX_JSONLOGIC_NODES / 10;

/// The language a rule is written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleKind {
    /// The query language. Its evaluation has no step limit: every term is evaluated at most once, so the steps are at
    /// most the terms and list elements of the rule and, for each comparison, the text it reads of the context.
    Query,
    /// A JSON Logic document. Its evaluation ends at [`MAX_STEPS`].
    JsonLogic,
}

impl RuleKind {
    /// The name in the log.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::RuleKind;
    ///
    /// assert_eq!(RuleKind::JsonLogic.name(), "jsonlogic");
    /// ```
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::JsonLogic => "jsonlogic",
        }
    }
}

/// The costly rules of one evaluation: those that took [`COSTLY_STEPS`] or more, or have [`COSTLY_NODES`] or more. The
/// one that took the most steps is named.
///
/// # Examples
///
/// ```
/// use semaffore_eval::{COSTLY_STEPS, RuleCost, RuleKind};
///
/// let cost = RuleCost {
///     rule_index: 0,
///     kind: RuleKind::Query,
///     steps: COSTLY_STEPS,
///     nodes: 0,
///     most_nodes: 0,
/// };
/// assert_eq!(cost.kind.name(), "query");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleCost {
    /// Position of the named rule in the targeting of the flag.
    pub rule_index: usize,
    /// The language of the named rule.
    pub kind: RuleKind,
    /// Steps of the named rule in this evaluation: of [`MAX_STEPS`] for [`RuleKind::JsonLogic`] (plus one for the rule
    /// and one for each membership term); see [`RuleKind::Query`].
    pub steps: usize,
    /// Nodes of the named rule, of [`MAX_JSONLOGIC_NODES`]; 0 for [`RuleKind::Query`].
    pub nodes: usize,
    /// Most nodes of any costly rule of this evaluation.
    pub most_nodes: usize,
}

/// The answer. It borrows from the flag it was made from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome<'a> {
    /// Health of the segment lookups.
    pub segment_status: SegmentStatus,
    /// The rules that could not be evaluated (a JSON Logic rule that fails or exceeds its budget): they did not match.
    /// Only the place of the rule is named, never the context or the document, so a caller can count or log it.
    pub rule_failures: Vec<RuleFailure>,
    /// The costly rule of this evaluation that took the most steps, whether it matched or not. `None` for ordinary
    /// rules.
    pub costly_rule: Option<RuleCost>,
    /// Variation name; [`SDK_DEFAULT`] when the flag serves no variation.
    pub variation: Cow<'a, str>,
    /// The value of the variation (`None` when no variation is served).
    pub value: Option<Cow<'a, Value>>,
    /// Reason.
    pub reason: Reason,
    /// Error code, with [`Reason::Error`].
    pub error_code: Option<ErrorCode>,
    /// With [`ErrorCode::TargetingKeyMissing`]: why there was no key.
    pub no_key: Option<NoKey>,
    /// A client may cache the answer.
    pub cacheable: bool,
    /// The flag uses a segment whose members live in a store, so whoever writes the answer drops the cacheable keys
    /// of the flag's own metadata. The engine does not know the segments: whoever does sets it.
    pub dynamic_segment: bool,
    /// Name of the rule that gave the answer.
    pub rule_name: Option<Cow<'a, str>>,
    /// Whether events of the flag are exported.
    pub track_events: bool,
    /// Version of the flag after the scheduled steps that are due.
    pub version: Option<Cow<'a, str>>,
    /// Metadata of the flag. An answer of a named rule carries `evaluatedRuleName` too, which whoever writes the
    /// answer adds from [`Outcome::evaluated_rule_name`]: a map of its own for each rule would grow as rules times
    /// metadata.
    pub metadata: &'a AnswerMetadata,
    /// Where the written form of this answer is kept, for a variation served by a rule of the flag as loaded.
    pub written: Option<&'a AnswerSlot>,
}

impl Outcome<'_> {
    /// The `evaluatedRuleName` of the answer's metadata: the name of the rule that answered, when it has one.
    #[must_use]
    pub fn evaluated_rule_name(&self) -> Option<&str> {
        self.rule_name.as_deref().filter(|name| !name.is_empty())
    }

    /// The same answer holding its own copy of what it borrowed from a stage built for it, with the metadata of the
    /// flag that stays.
    fn into_owned(self, metadata: &AnswerMetadata) -> Outcome<'_> {
        let owned = |text: Cow<'_, str>| Cow::Owned(text.into_owned());
        Outcome {
            segment_status: self.segment_status,
            rule_failures: self.rule_failures,
            costly_rule: self.costly_rule,
            variation: owned(self.variation),
            value: self.value.map(|value| Cow::Owned(value.into_owned())),
            reason: self.reason,
            error_code: self.error_code,
            no_key: self.no_key,
            cacheable: self.cacheable,
            dynamic_segment: self.dynamic_segment,
            rule_name: self.rule_name.map(owned),
            track_events: self.track_events,
            version: self.version.map(owned),
            metadata,
            // the slot is of a stage built for this answer alone
            written: None,
        }
    }
}

/// Inline slot indices for a rule's answers (`place + 1`, fitting `MOST_SLOTS = 32` in one byte).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
enum RuleSlots {
    #[default]
    None,
    One(NonZeroU8),
    Many(Box<[Option<NonZeroU8>]>),
}

impl RuleSlots {
    fn get(&self, place: usize) -> Option<usize> {
        let slot = match self {
            Self::None => None,
            Self::One(slot) => (place == 0).then_some(*slot),
            Self::Many(slots) => slots.get(place).copied().flatten(),
        }?;
        usize::from(slot.get()).checked_sub(1)
    }

    fn from_iter(iter: impl Iterator<Item = Option<usize>>) -> Self {
        let packed = |slot: Option<usize>| {
            slot.and_then(|at| u8::try_from(at.checked_add(1)?).ok())
                .and_then(NonZeroU8::new)
        };
        let mut iter = iter.map(packed);
        let Some(first) = iter.next() else {
            return Self::None;
        };
        let Some(second) = iter.next() else {
            return first.map_or(Self::None, Self::One);
        };
        let mut many = Vec::with_capacity(iter.size_hint().0.saturating_add(2));
        many.push(first);
        many.push(second);
        many.extend(iter);
        Self::Many(many.into_boxed_slice())
    }
}

/// The precomputed evaluation metadata for one targeting rule.
#[derive(Debug, Clone, PartialEq)]
struct PreparedRule {
    condition: Condition,
    plan: Option<Box<PercentagePlan>>,
    variation_index: Option<NonZeroU16>,
    requires_bucketing: bool,
    dynamic: bool,
    written: RuleSlots,
}

/// The precomputed evaluation metadata for the default rule.
#[derive(Debug, Clone, PartialEq)]
struct PreparedDefault {
    plan: Option<Box<PercentagePlan>>,
    variation_index: Option<NonZeroU16>,
    requires_bucketing: bool,
    dynamic: bool,
    written: RuleSlots,
}

/// The flag as it serves between two dates of its scheduled steps.
#[derive(Debug, Clone)]
pub(crate) struct Stage {
    pub(crate) flag: Flag,
    rules: Box<[PreparedRule]>,
    default_rule: Option<PreparedDefault>,
    /// The slots that the rules name by place: rules that give the same answer share one.
    written: Box<[AnswerSlot]>,
    /// The one copy of the flag's metadata: steps do not change it.
    pub(crate) metadata: AnswerMetadata,
    /// The 64-bit FNV-1a hash of the JSON of the flag as loaded, computed on first use.
    content_hash: OnceLock<Option<u64>>,
}

impl PartialEq for Stage {
    fn eq(&self, other: &Self) -> bool {
        self.flag == other.flag
            && self.rules == other.rules
            && self.default_rule == other.default_rule
            && self.metadata == other.metadata
    }
}

/// The query of a rule, settled when the flag is loaded.
#[derive(Debug, Clone, PartialEq)]
enum Condition {
    /// No query, or a blank one: every context matches.
    Always,
    Query(Arc<Query>),
    /// A query that did not parse: no context matches.
    Never,
}

fn plan_of(
    rule: &Rule,
    variations: Option<&semaffore_config::Variations>,
) -> Option<Box<PercentagePlan>> {
    let shares = rule.percentage.as_ref().filter(|p| !p.is_empty())?;
    Some(Box::new(PercentagePlan::new(shares.iter(), variations)))
}

fn compact_index(index: Option<usize>) -> Option<NonZeroU16> {
    u16::try_from(index?.checked_add(1)?)
        .ok()
        .and_then(NonZeroU16::new)
}

fn expand_index(index: Option<NonZeroU16>) -> Option<usize> {
    usize::from(index?.get()).checked_sub(1)
}

/// Most slots of one stage: with [`crate::LONGEST_HELD_TEXT`] it bounds what the answers of a flag can hold.
const MOST_SLOTS: usize = 32;

/// What two answers of the rules of a stage have to share for one slot to serve both: the variation and everything of
/// the rule that reaches the bytes.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Answered<'a> {
    variant: &'a str,
    rule_name: Option<&'a str>,
    targeted: bool,
    dynamic: bool,
}

/// The slots of a stage while its rules are prepared: the first [`MOST_SLOTS`] different answers have one.
#[derive(Default)]
struct SlotPlaces<'a>(BTreeMap<Answered<'a>, usize>);

impl<'a> SlotPlaces<'a> {
    fn place(&mut self, answered: Answered<'a>) -> Option<usize> {
        let next = self.0.len();
        match self.0.entry(answered) {
            Entry::Occupied(held) => Some(*held.get()),
            Entry::Vacant(free) => (next < MOST_SLOTS).then(|| *free.insert(next)),
        }
    }

    /// The slot of each answer a rule can give, by its place in the percentage plan (which walks the names last to
    /// first). A disabled targeting rule gives none, and a progressive rule keeps none: what it serves changes with the
    /// date.
    fn of_rule(&mut self, rule: &'a Rule, targeted: bool) -> RuleSlots {
        if rule.progressive_rollout.is_some() || (targeted && rule.disable.unwrap_or(false)) {
            return RuleSlots::None;
        }
        let rule_name = rule
            .name
            .as_deref()
            .filter(|name| targeted && !name.is_empty());
        let dynamic = is_dynamic(rule);
        let mut place = |variant: &'a str| {
            self.place(Answered {
                variant,
                rule_name,
                targeted,
                dynamic,
            })
        };
        match rule.percentage.as_ref().filter(|shares| !shares.is_empty()) {
            Some(shares) => RuleSlots::from_iter(shares.iter().rev().map(|(name, _)| place(name))),
            None => RuleSlots::from_iter(rule.variation.as_deref().map(place).into_iter()),
        }
    }
}

fn condition_of(rule: &Rule, queries: &Queries) -> Condition {
    match rule.query.as_deref() {
        None => Condition::Always,
        Some(text) if text.trim().is_empty() => Condition::Always,
        Some(text) => queries
            .shared(text)
            .map_or(Condition::Never, Condition::Query),
    }
}

impl Stage {
    /// `keeps` is false for a stage built for one evaluation: it has no slot, so none is allocated.
    pub(crate) fn new(
        flag: Flag,
        queries: &Queries,
        metadata: AnswerMetadata,
        keeps: bool,
    ) -> Self {
        let mut places = SlotPlaces::default();
        // the default rule first: it answers most, so it is not the one to be left without a slot
        let default_written = flag
            .default_rule
            .as_ref()
            .filter(|_| keeps)
            .map_or(RuleSlots::None, |rule| places.of_rule(rule, false));
        let variations = flag.variations();
        let rules = flag
            .targeting
            .iter()
            .flatten()
            .map(|rule| PreparedRule {
                condition: condition_of(rule, queries),
                plan: plan_of(rule, variations),
                variation_index: compact_index(
                    rule.variation
                        .as_deref()
                        .and_then(|name| variations?.position(name)),
                ),
                requires_bucketing: rule_requires_bucketing(rule),
                dynamic: is_dynamic(rule),
                written: if keeps {
                    places.of_rule(rule, true)
                } else {
                    RuleSlots::None
                },
            })
            .collect();
        let default_rule = flag.default_rule.as_ref().map(|rule| PreparedDefault {
            plan: plan_of(rule, variations),
            variation_index: compact_index(
                rule.variation
                    .as_deref()
                    .and_then(|name| variations?.position(name)),
            ),
            requires_bucketing: rule_requires_bucketing(rule),
            dynamic: is_dynamic(rule),
            written: default_written,
        });
        let written = std::iter::repeat_with(AnswerSlot::default)
            .take(places.0.len())
            .collect();
        drop(places);
        Self {
            written,
            rules,
            default_rule,
            metadata,
            flag,
            content_hash: OnceLock::new(),
        }
    }

    pub(crate) fn content_hash(&self) -> Option<u64> {
        *self.content_hash.get_or_init(|| {
            struct HashWriter(FnvHasher);

            impl io::Write for HashWriter {
                fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                    self.0.write(buf);
                    Ok(buf.len())
                }

                fn flush(&mut self) -> io::Result<()> {
                    Ok(())
                }
            }

            let mut writer = HashWriter(FnvHasher::default());
            gojson::to_writer(&mut writer, &self.flag).ok()?;
            Some(writer.0.finish())
        })
    }

    fn prepared_rule(&self, rule_index: usize) -> Option<&PreparedRule> {
        self.rules.get(rule_index)
    }

    /// The value of a variation, using the pre-resolved index when present.
    #[must_use]
    pub(crate) fn value_at(&self, variation: &str, index: Option<usize>) -> Option<Cow<'_, Value>> {
        let variations = self.flag.variations()?;
        index
            .map_or_else(|| variations.get(variation), |at| variations.value_at(at))
            .map(Cow::Borrowed)
    }

    /// The slot of the answer of a targeting rule, or of the default rule with no index, at `place` of its plan.
    fn slot(&self, rule_index: Option<usize>, place: usize) -> Option<&AnswerSlot> {
        let slots = match rule_index {
            Some(at) => &self.prepared_rule(at)?.written,
            None => &self.default_rule.as_ref()?.written,
        };
        self.written.get(slots.get(place)?)
    }

    /// The answer slots of this stage.
    pub(crate) fn slots(&self) -> &[AnswerSlot] {
        &self.written
    }

    /// Attach `budget` to every answer slot of this stage.
    pub(crate) fn set_budget(&mut self, budget: &Arc<HeldBudget>) {
        for slot in &mut self.written {
            slot.set_budget(budget);
        }
    }

    /// The metadata of the flag.
    pub(crate) const fn metadata(&self) -> &AnswerMetadata {
        &self.metadata
    }
}

/// An answer that serves no variation.
fn unserved(stage: &Stage, reason: Reason) -> Outcome<'_> {
    Outcome {
        rule_failures: Vec::new(),
        costly_rule: None,
        segment_status: SegmentStatus::None,
        variation: Cow::Borrowed(SDK_DEFAULT),
        value: None,
        reason,
        error_code: None,
        no_key: None,
        cacheable: false,
        dynamic_segment: false,
        rule_name: None,
        track_events: stage.flag.track_events.unwrap_or(true),
        version: stage.flag.version.as_deref().map(Cow::Borrowed),
        metadata: stage.metadata(),
        written: None,
    }
}

/// An error answer; `tally` is what the rules told before the error (empty for an exit before any rule ran).
fn failed(stage: &Stage, code: ErrorCode, tally: Tally) -> Outcome<'_> {
    Outcome {
        rule_failures: tally.failures,
        costly_rule: tally.costly,
        error_code: Some(code),
        ..unserved(stage, Reason::Error)
    }
}

pub(crate) fn rule_requires_bucketing(rule: &Rule) -> bool {
    rule.percentage.as_ref().is_some_and(|p| !p.is_empty()) || rule.progressive_rollout.is_some()
}

/// The evaluation date in nanoseconds since the epoch: the `currentDateTime` of the context (RFC 3339 only, as
/// semaphore reads it) or the clock.
fn cached_date(cached: Option<&Cell<Option<i128>>>, ctx: &Context, clock: &dyn Clock) -> i128 {
    cached.map_or_else(
        || current_date(ctx, clock),
        |cell| {
            cell.get().unwrap_or_else(|| {
                let now = current_date(ctx, clock);
                cell.set(Some(now));
                now
            })
        },
    )
}

fn current_date(ctx: &Context, clock: &dyn Clock) -> i128 {
    let read = |name: &str| -> Option<i128> {
        let text = ctx.attribute(name)?.get("currentDateTime")?.as_str()?;
        semaffore_config::parse_current_date_time(text)
    };
    read("semaphore")
        .or_else(|| read("gofeatureflag"))
        .unwrap_or_else(|| clock.now().as_nanosecond())
}

fn bucketing_key<'a>(flag: &PreparedFlag, ctx: &'a Context) -> Result<&'a str, NoKey> {
    // semaphore `GetBucketingKeyValue`: an empty bucketing key is an unset one
    let named = flag
        .bucketing_key
        .as_deref()
        .filter(|path| !path.is_empty());
    let (value, empty) = match named {
        Some(path) => {
            let mut current: Option<&'a Value> = None;
            for (i, part) in path.split('.').enumerate() {
                current = if i == 0 {
                    ctx.attribute(part)
                } else {
                    current
                        .and_then(Value::as_object)
                        .ok_or(NoKey::Missing)?
                        .get(part)
                };
                if current.is_none() {
                    return Err(NoKey::Missing);
                }
            }
            let value = current.and_then(Value::as_str).ok_or(NoKey::Missing)?;
            (value, NoKey::EmptyValue)
        }
        None => (ctx.key.as_str(), NoKey::Missing),
    };
    if value.is_empty() && flag.requires_bucketing() {
        return Err(empty);
    }
    Ok(value)
}

fn is_dynamic(rule: &Rule) -> bool {
    if rule.progressive_rollout.is_some() {
        return true;
    }
    rule.percentage.as_ref().is_some_and(|p| {
        !p.is_empty() && !p.iter().any(|(_, v)| v.to_bits() == 100.0_f64.to_bits())
    })
}

/// Go: `Time.Sub` saturates a `Duration` (int64 nanoseconds), then `Seconds()` adds the whole seconds and the rest.
fn progressive_seconds(from: i128, to: i128) -> f64 {
    let nanos = i64::try_from(to.saturating_sub(from)).unwrap_or(if to < from {
        i64::MIN
    } else {
        i64::MAX
    });
    int_to_float(nanos.saturating_div(1_000_000_000))
        + int_to_float(nanos.checked_rem(1_000_000_000).unwrap_or(0)) / 1e9
}

/// `current` held to `0..=100_000` and, against float rounding past a step, between the two endpoints. The Go relay
/// has the first bound only.
fn clamp_progressive(initial_pct: f64, end_pct: f64, current: f64) -> f64 {
    let full = 100.0 * MULTIPLIER;
    // two NaN endpoints would be NaN bounds, on which `f64::clamp` panics
    if !(initial_pct.is_finite() && end_pct.is_finite()) {
        return current.clamp(0.0, full);
    }
    let low = initial_pct.min(end_pct).clamp(0.0, full);
    let high = initial_pct.max(end_pct).clamp(0.0, full);
    current.clamp(low, high)
}

/// The scaled percentage (`0.0..=100_000.0`) of a progressive rollout at `now`, or `None` when the window is empty.
fn progressive_current(
    (initial_date, end_date): (i128, i128),
    (raw_initial, raw_end): (f64, f64),
    now: i128,
) -> Option<f64> {
    if end_date <= initial_date {
        return None;
    }
    let initial_pct = raw_initial * MULTIPLIER;
    let mut end_pct = raw_end;
    if end_pct == 0.0 || end_pct > 100.0 {
        end_pct = 100.0;
    }
    end_pct *= MULTIPLIER;
    let current = if now >= end_date {
        end_pct
    } else {
        let total = progressive_seconds(initial_date, end_date);
        let ramp = progressive_seconds(initial_date, now) * ((end_pct - initial_pct) / total);
        ramp + initial_pct
    };
    Some(clamp_progressive(initial_pct, end_pct, current))
}

fn progressive<'a>(rule: &'a Rule, flag_key_hash: u32, key: &str, now: i128) -> Option<&'a str> {
    let rollout = rule.progressive_rollout.as_ref()?;
    let (initial, end) = (rollout.initial.as_ref()?, rollout.end.as_ref()?);
    let (initial_date, end_date) = (initial.date?.unix_nanos(), end.date?.unix_nanos());
    let (initial_variation, end_variation) = (initial.variation.as_ref()?, end.variation.as_ref()?);
    if end_date <= initial_date {
        return None;
    }
    if now < initial_date {
        return Some(initial_variation);
    }
    let current = progressive_current(
        (initial_date, end_date),
        (
            initial.percentage.unwrap_or(0.0),
            end.percentage.unwrap_or(0.0),
        ),
        now,
    )?;
    let bucket = hash_from(flag_key_hash, key, trunc_u32(100.0 * MULTIPLIER));
    Some(if bucket < trunc_u32(current) {
        end_variation
    } else {
        initial_variation
    })
}

/// What the rules of a flag told while they were evaluated.
#[derive(Default)]
struct Tally {
    status: SegmentStatus,
    failures: Vec<RuleFailure>,
    costly: Option<RuleCost>,
}

impl Tally {
    /// Keep a costly rule: the one with the most steps is named, the most nodes are kept from any.
    fn note_cost(&mut self, rule_index: usize, root: &Node, steps: usize) {
        let (kind, nodes) = match root {
            Node::JsonLogic(logic) => (RuleKind::JsonLogic, logic.nodes()),
            Node::Paren { .. }
            | Node::Logical { .. }
            | Node::Present(_)
            | Node::Compare { .. }
            | Node::Segment(_) => (RuleKind::Query, 0),
        };
        if steps < COSTLY_STEPS && nodes < COSTLY_NODES {
            return;
        }
        let kept = self.costly;
        let most_nodes = kept.map_or(nodes, |cost| cost.most_nodes.max(nodes));
        let cost = match kept {
            Some(cost) if cost.steps >= steps => RuleCost { most_nodes, ..cost },
            Some(_) | None => RuleCost {
                rule_index,
                kind,
                steps,
                nodes,
                most_nodes,
            },
        };
        self.costly = Some(cost);
    }
}

fn rule_matches<'c>(
    condition: &Condition,
    (rule_index, rule): (usize, &Rule),
    (ctx, folds): (&'c Context, &mut Folds<'c>),
    inputs: EvalInputs<'_>,
    tally: &mut Tally,
) -> bool {
    let EvalInputs {
        segments, steps, ..
    } = inputs;
    let query = match condition {
        Condition::Always => return true,
        Condition::Query(query) => query,
        Condition::Never => return false,
    };
    let eval_ctx = ctx.eval_context();
    // every term of a rule that reached one is looked up, once: one failure makes the status. A rule decided before
    // its first segment term makes no lookup and reports no status (semaphore's first pass)
    let Evaluated {
        result,
        steps: taken,
        segment_status,
    } = query.evaluate_in(&eval_ctx, segments, folds);
    if let Some(steps) = steps {
        steps.set(steps.get().saturating_add(taken));
    }
    tally.note_cost(rule_index, &query.root, taken);
    tally.status = tally.status.max(segment_status.unwrap_or_default());
    match result {
        Ok(semaffore_rules::Match::Yes) => true,
        Ok(semaffore_rules::Match::Unknown) => {
            rule.on_error == Some(semaffore_config::OnError::Match)
        }
        Ok(semaffore_rules::Match::No) => false,
        Err(error) => {
            tally.failures.push(RuleFailure {
                rule_index,
                limit: matches!(
                    error,
                    semaffore_rules::EvalError::JsonLogicLimit
                        | semaffore_rules::EvalError::JsonLogicOutputLimit
                ),
            });
            false
        }
    }
}

fn rule_variation<'a>(
    (rule, plan, fixed_index): (&'a Rule, Option<&'a PercentagePlan>, Option<usize>),
    (flag_key, flag_key_hash): (&str, Option<u32>),
    key: &str,
    now: Option<i128>,
) -> Option<(&'a str, Option<usize>, usize)> {
    if rule.progressive_rollout.is_some() {
        let prefix = flag_key_hash.unwrap_or_else(|| fnv1a_prefix(flag_key));
        return progressive(rule, prefix, key, now?).map(|name| (name, None, 0));
    }
    if let Some(plan) = plan {
        let prefix = flag_key_hash.unwrap_or_else(|| fnv1a_prefix(flag_key));
        return plan.serving(prefix, key);
    }
    rule.variation.as_deref().map(|name| (name, fixed_index, 0))
}

/// What an evaluation reads besides the flag and the context: the time and the segments.
#[derive(Clone, Copy)]
pub struct EvalInputs<'a> {
    clock: &'a dyn Clock,
    segments: &'a dyn SegmentLookup,
    steps: Option<&'a Cell<usize>>,
    date: Option<&'a Cell<Option<i128>>>,
}

impl<'a> EvalInputs<'a> {
    /// The clock of the evaluation and the segment lookup.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{Clock, EvalInputs};
    /// use semaffore_rules::NoSegments;
    ///
    /// struct Epoch;
    ///
    /// impl Clock for Epoch {
    ///     fn now(&self) -> jiff::Timestamp {
    ///         jiff::Timestamp::UNIX_EPOCH
    ///     }
    /// }
    ///
    /// let inputs = EvalInputs::new(&Epoch, &NoSegments);
    /// # let _ = inputs;
    /// ```
    #[must_use]
    pub fn new(clock: &'a dyn Clock, segments: &'a dyn SegmentLookup) -> Self {
        Self {
            clock,
            segments,
            steps: None,
            date: None,
        }
    }

    /// Cache the resolved evaluation date in `date` across multiple flags of one request so `currentDateTime` and
    /// `clock.now()` run at most once per bulk evaluation (and never when no flag reads a date).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::cell::Cell;
    /// use semaffore_eval::{Clock, EvalInputs};
    /// use semaffore_rules::NoSegments;
    ///
    /// struct Epoch;
    ///
    /// impl Clock for Epoch {
    ///     fn now(&self) -> jiff::Timestamp {
    ///         jiff::Timestamp::UNIX_EPOCH
    ///     }
    /// }
    ///
    /// let date = Cell::new(None);
    /// let _inputs = EvalInputs::new(&Epoch, &NoSegments).with_date_cache(&date);
    /// ```
    #[must_use]
    pub const fn with_date_cache(self, date: &'a Cell<Option<i128>>) -> Self {
        Self {
            date: Some(date),
            ..self
        }
    }

    /// Add the steps that the rules take ([`Query::evaluate_counted`]) to `steps`. The answer does not depend on it.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::cell::Cell;
    ///
    /// use semaffore_config::Flags;
    /// use semaffore_eval::{Clock, Context, EvalInputs, PreparedFlag, Queries, evaluate};
    /// use semaffore_rules::NoSegments;
    ///
    /// struct Epoch;
    ///
    /// impl Clock for Epoch {
    ///     fn now(&self) -> jiff::Timestamp {
    ///         jiff::Timestamp::UNIX_EPOCH
    ///     }
    /// }
    ///
    /// let (flags, _) = Flags::from_yaml_noting(
    ///     r#"
    /// banner:
    ///   variations: {old: "a", new: "b"}
    ///   targeting:
    ///     - {query: 'key eq "user-1"', variation: new}
    ///   defaultRule: {variation: old}
    /// "#,
    /// )?;
    /// let queries = Queries::for_flags(flags.0.values());
    /// let banner = PreparedFlag::new_at(flags.0["banner"].clone(), &queries, i128::MIN);
    /// let steps = Cell::new(0);
    /// let inputs = EvalInputs::new(&Epoch, &NoSegments).counting(&steps);
    /// let _ = evaluate(&banner, "banner", &Context::default(), inputs);
    /// assert_eq!(steps.get(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub const fn counting(self, steps: &'a Cell<usize>) -> Self {
        Self {
            steps: Some(steps),
            ..self
        }
    }
}

impl std::fmt::Debug for EvalInputs<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvalInputs").finish_non_exhaustive()
    }
}

/// Evaluate `original` (the flag named `flag_key`) for `ctx`, after the scheduled steps that are due.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{Clock, Context, EvalInputs, PreparedFlag, Queries, Reason, evaluate};
/// use semaffore_rules::NoSegments;
///
/// struct Epoch;
///
/// impl Clock for Epoch {
///     fn now(&self) -> jiff::Timestamp {
///         jiff::Timestamp::UNIX_EPOCH
///     }
/// }
///
/// let (flags, _) = Flags::from_yaml_noting(
///     r#"
/// banner:
///   variations: {old: "a", new: "b"}
///   targeting:
///     - {query: 'key eq "user-1"', variation: new}
///   defaultRule: {variation: old}
/// "#,
/// )?;
/// let queries = Queries::for_flags(flags.0.values());
/// let context = Context {
///     key: "user-1".to_owned(),
///     ..Context::default()
/// };
/// let banner = PreparedFlag::new_at(flags.0["banner"].clone(), &queries, i128::MIN);
/// let inputs = EvalInputs::new(&Epoch, &NoSegments);
/// let outcome = evaluate(&banner, "banner", &context, inputs);
/// assert_eq!(outcome.variation, "new");
/// assert_eq!(outcome.reason, Reason::TargetingMatch);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn evaluate<'a>(
    original: &'a PreparedFlag,
    flag_key: &str,
    ctx: &Context,
    inputs: EvalInputs<'_>,
) -> Outcome<'a> {
    evaluate_folding(original, flag_key, ctx, inputs, &mut Folds::default())
}

/// [`evaluate`] for one of several flags of a request: `folds` holds the attributes folded for the flags before, so
/// each is folded once for the request.
#[must_use]
pub fn evaluate_folding<'a, 'c>(
    original: &'a PreparedFlag,
    flag_key: &str,
    ctx: &'c Context,
    inputs: EvalInputs<'_>,
    folds: &mut Folds<'c>,
) -> Outcome<'a> {
    // semaphore reads the date for each flag that depends on it, so a flag that does not reads none
    let Some(now) = original
        .reads_date()
        .then(|| cached_date(inputs.date, ctx, inputs.clock))
    else {
        // no date of this flag is ever compared, so it has no scheduled step either
        return on_stage(
            original,
            original.loaded(),
            flag_key,
            (ctx, None, folds),
            inputs,
        );
    };
    if let Some(stage) = original.at(now) {
        return on_stage(original, stage, flag_key, (ctx, Some(now), folds), inputs);
    }
    let stepped = original.stepped(now);
    on_stage(
        original,
        &stepped,
        flag_key,
        (ctx, Some(now), folds),
        inputs,
    )
    .into_owned(original.metadata())
}

fn unkeyed(stage: &Stage, why: NoKey) -> Outcome<'_> {
    Outcome {
        no_key: Some(why),
        ..failed(stage, ErrorCode::TargetingKeyMissing, Tally::default())
    }
}

/// Whether no date changes what the flag answers.
fn never_changes(flag: &PreparedFlag) -> bool {
    flag.experimentation.is_none() && flag.scheduled_rollout.as_ref().is_none_or(|s| s.is_empty())
}

/// Whether the date `now` is outside the experimentation window of the flag.
fn experiment_over(flag: &Flag, now: Option<i128>) -> bool {
    flag.experimentation
        .as_deref()
        .zip(now)
        .is_some_and(|(e, now)| {
            e.start.is_some_and(|s| now < s.unix_nanos())
                || e.end.is_some_and(|end| now > end.unix_nanos())
        })
}

/// The variation a flag serves and why, before the answer is made of it.
#[derive(Clone, Copy)]
struct Chosen<'a> {
    variation: &'a str,
    variation_index: Option<usize>,
    /// The place in the percentage plan of the rule; 0 for a rule without one.
    place: usize,
    reason: Reason,
    /// The targeting rule that answered; `None` for the default rule.
    rule_index: Option<usize>,
    cacheable: bool,
}

/// A rule that has to answer cannot: the flag is misconfigured.
struct Unservable;

/// The choice of the first targeting rule that matches; `None` when none does.
fn targeted<'a, 'c>(
    stage: &'a Stage,
    (flag_key, key, static_flag): ((&str, Option<u32>), &str, bool),
    (ctx, now, folds): (&'c Context, Option<i128>, &mut Folds<'c>),
    inputs: EvalInputs<'_>,
    tally: &mut Tally,
) -> Result<Option<Chosen<'a>>, Unservable> {
    let rules = stage.flag.targeting.as_deref().unwrap_or(&[]);
    for (rule_index, rule) in rules.iter().enumerate() {
        let Some(prepared) = stage.prepared_rule(rule_index) else {
            return Err(Unservable);
        };
        if key.is_empty() && prepared.requires_bucketing {
            return Err(Unservable);
        }
        if rule.disable.unwrap_or(false)
            || !rule_matches(
                &prepared.condition,
                (rule_index, rule),
                (ctx, &mut *folds),
                inputs,
                tally,
            )
        {
            continue;
        }
        let Some((variation, variation_index, place)) = rule_variation(
            (
                rule,
                prepared.plan.as_deref(),
                expand_index(prepared.variation_index),
            ),
            flag_key,
            key,
            now,
        ) else {
            return Err(Unservable);
        };
        let reason = if prepared.dynamic {
            Reason::TargetingMatchSplit
        } else {
            Reason::TargetingMatch
        };
        return Ok(Some(Chosen {
            variation,
            variation_index,
            place,
            reason,
            rule_index: Some(rule_index),
            cacheable: rule.progressive_rollout.is_none() && static_flag,
        }));
    }
    Ok(None)
}

/// The choice of the default rule.
fn by_default<'a>(
    stage: &'a Stage,
    (flag_key, key, static_flag): ((&str, Option<u32>), &str, bool),
    now: Option<i128>,
) -> Result<Chosen<'a>, Unservable> {
    let (Some(default), Some(prepared)) = (
        stage.flag.default_rule.as_ref(),
        stage.default_rule.as_ref(),
    ) else {
        return Err(Unservable);
    };
    if key.is_empty() && prepared.requires_bucketing {
        return Err(Unservable);
    }
    let Some((variation, variation_index, place)) = rule_variation(
        (
            default,
            prepared.plan.as_deref(),
            expand_index(prepared.variation_index),
        ),
        flag_key,
        key,
        now,
    ) else {
        return Err(Unservable);
    };
    let reason = if prepared.dynamic {
        Reason::Split
    } else if stage.flag.targeting.as_ref().is_none_or(|r| r.is_empty()) {
        Reason::Static
    } else {
        Reason::Default
    };
    Ok(Chosen {
        variation,
        variation_index,
        place,
        reason,
        rule_index: None,
        cacheable: default.progressive_rollout.is_none() && static_flag,
    })
}

/// The answer that serves `chosen`, with what the rules told.
fn served<'a>(stage: &'a Stage, chosen: Chosen<'a>, tally: Tally) -> Outcome<'a> {
    let flag = &stage.flag;
    Outcome {
        rule_failures: tally.failures,
        costly_rule: tally.costly,
        segment_status: tally.status,
        value: stage.value_at(chosen.variation, chosen.variation_index),
        variation: Cow::Borrowed(chosen.variation),
        reason: chosen.reason,
        error_code: None,
        no_key: None,
        cacheable: chosen.cacheable && tally.status == SegmentStatus::None,
        dynamic_segment: false,
        metadata: stage.metadata(),
        rule_name: chosen
            .rule_index
            .and_then(|at| flag.targeting.as_deref()?.get(at))
            .and_then(|rule| rule.name.as_deref())
            .map(Cow::Borrowed),
        track_events: flag.track_events.unwrap_or(true),
        version: flag.version.as_deref().map(Cow::Borrowed),
        written: stage.slot(chosen.rule_index, chosen.place),
    }
}

/// The answer of the flag as `stage` has it, at the date `now`; no date for a flag that compares none.
fn on_stage<'a, 'c>(
    original: &PreparedFlag,
    stage: &'a Stage,
    flag_key: &str,
    (ctx, now, folds): (&'c Context, Option<i128>, &mut Folds<'c>),
    inputs: EvalInputs<'_>,
) -> Outcome<'a> {
    let flag = &stage.flag;
    let key = match bucketing_key(original, ctx) {
        Ok(key) => key,
        Err(why) => return unkeyed(stage, why),
    };
    let static_flag = never_changes(original);
    if flag.disable.unwrap_or(false) || experiment_over(flag, now) {
        return Outcome {
            cacheable: static_flag,
            ..unserved(stage, Reason::Disabled)
        };
    }
    let mut tally = Tally::default();
    let keys = ((flag_key, original.flag_key_hash()), key, static_flag);
    let chosen = match targeted(stage, keys, (ctx, now, folds), inputs, &mut tally) {
        Ok(Some(chosen)) => Ok(chosen),
        Ok(None) => by_default(stage, keys, now),
        Err(unservable) => Err(unservable),
    };
    match chosen {
        Ok(chosen) => served(stage, chosen, tally),
        Err(Unservable) => failed(stage, ErrorCode::FlagConfig, tally),
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every `from < to` across all `i128`, `progressive_seconds` is finite and positive (`1e-9..=9_223_372_037.0`), so rollout interpolation never divides by zero.
    #[kani::proof]
    fn progressive_seconds_positive_and_finite() {
        let from: i128 = kani::any();
        let to: i128 = kani::any();
        kani::assume(to > from);
        let secs = progressive_seconds(from, to);
        assert!(secs.is_finite());
        assert!(secs >= 1e-9 && secs <= 9_223_372_037.0);
    }

    /// For every valid scaled endpoint pair in `f64` and every non-NaN `current`, `clamp_progressive` never panics, is finite, lies between the endpoints in `[0, 100_000]`, and `trunc_u32` is `<= 100_000`.
    #[kani::proof]
    fn progressive_clamp_bounds() {
        let initial_pct: f64 = kani::any();
        let end_pct: f64 = kani::any();
        let current: f64 = kani::any();
        kani::assume(initial_pct.is_finite() && (0.0..=100_000.0).contains(&initial_pct));
        kani::assume(end_pct.is_finite() && (initial_pct..=100_000.0).contains(&end_pct));
        kani::assume(!current.is_nan());
        let out = clamp_progressive(initial_pct, end_pct, current);
        assert!(out.is_finite());
        assert!(out >= initial_pct && out <= end_pct);
        assert!(trunc_u32(out) <= 100_000);
    }

    /// For boundary windows (`0`, `1 ns`, `1 s`, `100_000_000 s`, `i64::MAX`, `i64::MAX + 2`), boundary percentages (`0.0`, `1e-6`, `1.013`, `33.333`, `50.0`, `99.999`, `100.0`, `150.0`), and every `now` in `0..=i64::MAX + 2`, `progressive_current` returns `None` iff `end_date <= initial_date`, stays finite between the effective endpoints in `[0, 100_000]`, and `trunc_u32(current) <= 100_000`.
    #[kani::proof]
    fn progressive_interpolation_bounds() {
        let max_i64 = i128::from(i64::MAX);
        let windows = [
            0_i128,
            1,
            1_000_000_000,
            100_000_000_000_000_000,
            max_i64,
            max_i64.saturating_add(2),
        ];
        let initial_opts = [0.0_f64, 1e-6, 1.013, 33.333, 50.0, 99.999, 100.0];
        let end_opts = [0.0_f64, 1e-6, 1.013, 33.333, 50.0, 99.999, 100.0, 150.0];
        let w_idx: usize = kani::any();
        let i_idx: usize = kani::any();
        let e_idx: usize = kani::any();
        kani::assume(w_idx < windows.len());
        kani::assume(i_idx < initial_opts.len());
        kani::assume(e_idx < end_opts.len());
        let initial_date: i128 = 0;
        let end_date = windows[w_idx];
        let raw_initial = initial_opts[i_idx];
        let raw_end = end_opts[e_idx];
        kani::assume(raw_end >= raw_initial);
        let now: i128 = kani::any();
        kani::assume((0..=max_i64.saturating_add(2)).contains(&now));

        let result = progressive_current((initial_date, end_date), (raw_initial, raw_end), now);
        if end_date <= initial_date {
            assert!(result.is_none());
            return;
        }
        assert!(result.is_some());
        if let Some(current) = result {
            let eff_initial = raw_initial * MULTIPLIER;
            let eff_end = if raw_end == 0.0 || raw_end > 100.0 {
                100.0
            } else {
                raw_end
            } * MULTIPLIER;
            assert!(current.is_finite());
            assert!(current >= 0.0 && current <= 100.0 * MULTIPLIER);
            assert!(current >= eff_initial && current <= eff_end);
            assert!(trunc_u32(current) <= 100_000);
        }
    }
}
