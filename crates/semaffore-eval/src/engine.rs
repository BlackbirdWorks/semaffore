//! Evaluation of a flag (port of `InternalFlag.Value`, `selectVariation` and `Rule.evaluateWith`).

use std::collections::BTreeMap;

use jiff::Timestamp;
use semaffore_config::{Flag, Rule};
use semaffore_rules::{EvalContext, SegmentLookup, SegmentState};
use std::cell::Cell;

use serde_json::{Map, Value};

use crate::bucket::{MULTIPLIER, hash, percentage_variation, trunc_u32};
use crate::queries::Queries;
use crate::schedule;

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

/// A rule that could not be evaluated: it did not match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleFailure {
    /// Position of the rule in the targeting of the flag.
    pub rule_index: usize,
    /// The rule needed more work or memory than the limit allows (the relay's own limit), not a failure the Go library has.
    pub limit: bool,
}

/// The health of the segment lookups of an evaluation (semaphore `segment.Status`, the reported ones).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum SegmentStatus {
    /// No rule looked a segment up.
    #[default]
    None,
    /// Every lookup was answered.
    Healthy,
    /// A lookup was answered from a set that is older than it should be (the last refresh failed, or none worked for
    /// three intervals): the answers are used and the status says so (`StatusStale`).
    Stale,
    /// A lookup could not be answered: the failure policy of its segment applied.
    StoreError,
    /// A rule used a segment whose definition the connections cannot serve.
    NotConfigured,
}

impl SegmentStatus {
    /// The text of `semaphore_segmentStatus`, for a status that is reported (not healthy).
    #[must_use]
    pub const fn reported(self) -> Option<&'static str> {
        match self {
            Self::Stale => Some("STALE"),
            Self::StoreError => Some("STORE_ERROR"),
            Self::NotConfigured => Some("NOT_CONFIGURED"),
            Self::None | Self::Healthy => None,
        }
    }
}

/// The answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    /// Health of the segment lookups.
    pub segment_status: SegmentStatus,
    /// The rules that could not be evaluated (a JSON Logic rule that fails or exceeds its budget): they did not match.
    /// Only the place of the rule is named, never the context or the document, so a caller can count or log it.
    pub rule_failures: Vec<RuleFailure>,
    /// Variation name; [`SDK_DEFAULT`] when the flag serves no variation.
    pub variation: String,
    /// The value of the variation (`None` when no variation is served).
    pub value: Option<Value>,
    /// Reason.
    pub reason: Reason,
    /// Error code, with [`Reason::Error`].
    pub error_code: Option<ErrorCode>,
    /// A client may cache the answer.
    pub cacheable: bool,
    /// Name of the rule that gave the answer.
    pub rule_name: Option<String>,
    /// Whether events of the flag are exported.
    pub track_events: bool,
    /// Version of the flag after the scheduled steps that are due.
    pub version: Option<String>,
    /// Metadata of the flag, plus `evaluatedRuleName` when a named rule answered.
    pub metadata: Map<String, Value>,
}

fn flag_metadata(flag: &Flag, rule_name: Option<&str>) -> Map<String, Value> {
    let mut metadata: Map<String, Value> = flag
        .metadata
        .iter()
        .flatten()
        .filter_map(|(name, value)| Some((name.clone(), serde_json::to_value(value).ok()?)))
        .collect();
    if let Some(name) = rule_name.filter(|n| !n.is_empty()) {
        metadata.insert(
            "evaluatedRuleName".to_owned(),
            Value::String(name.to_owned()),
        );
    }
    metadata
}

/// An error answer; `rule_failures` are those told before the error (none for an exit before any rule ran).
fn failed(flag: &Flag, code: ErrorCode, rule_failures: Vec<RuleFailure>) -> Outcome {
    Outcome {
        rule_failures,
        segment_status: SegmentStatus::None,
        variation: SDK_DEFAULT.to_owned(),
        value: None,
        reason: Reason::Error,
        error_code: Some(code),
        cacheable: false,
        rule_name: None,
        track_events: flag.track_events.unwrap_or(true),
        version: flag.version.clone(),
        metadata: flag_metadata(flag, None),
    }
}

fn disabled(flag: &Flag, cacheable: bool) -> Outcome {
    Outcome {
        rule_failures: Vec::new(),
        segment_status: SegmentStatus::None,
        variation: SDK_DEFAULT.to_owned(),
        value: None,
        reason: Reason::Disabled,
        error_code: None,
        cacheable,
        rule_name: None,
        track_events: flag.track_events.unwrap_or(true),
        version: flag.version.clone(),
        metadata: flag_metadata(flag, None),
    }
}

fn rule_requires_bucketing(rule: &Rule) -> bool {
    rule.percentage.as_ref().is_some_and(|p| !p.is_empty()) || rule.progressive_rollout.is_some()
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

/// The evaluation date in nanoseconds since the epoch: the `currentDateTime` of the context (RFC 3339 only, as
/// semaphore reads it) or the clock.
fn current_date(ctx: &Context, clock: &dyn Clock) -> i128 {
    let read = |name: &str| -> Option<i128> {
        let text = ctx.attributes.get(name)?.get("currentDateTime")?.as_str()?;
        semaffore_config::parse_current_date_time(text)
    };
    read("semaphore")
        .or_else(|| read("gofeatureflag"))
        .unwrap_or_else(|| clock.now().as_nanosecond())
}

fn bucketing_key<'a>(flag: &Flag, ctx: &'a Context) -> Option<&'a str> {
    let value = match flag.bucketing_key.as_deref() {
        // semaphore returns the targeting key for an explicit empty bucketing key, empty or not, unchecked
        Some("") => return Some(ctx.key.as_str()),
        Some(path) => {
            let mut current: Option<&'a Value> = None;
            for (i, part) in path.split('.').enumerate() {
                current = if i == 0 {
                    ctx.attributes.get(part)
                } else {
                    current?.as_object()?.get(part)
                };
                current?;
            }
            current?.as_str()?
        }
        None => ctx.key.as_str(),
    };
    if value.is_empty() && requires_bucketing(flag) {
        return None;
    }
    Some(value)
}

fn is_dynamic(rule: &Rule) -> bool {
    if rule.progressive_rollout.is_some() {
        return true;
    }
    rule.percentage
        .as_ref()
        .is_some_and(|p| !p.is_empty() && !p.values().any(|v| v.to_bits() == 100.0_f64.to_bits()))
}

fn progressive(rule: &Rule, flag_key: &str, key: &str, now: i128) -> Option<String> {
    let rollout = rule.progressive_rollout.as_ref()?;
    let (initial, end) = (rollout.initial.as_ref()?, rollout.end.as_ref()?);
    let (initial_date, end_date) = (initial.date?.unix_nanos(), end.date?.unix_nanos());
    let (initial_variation, end_variation) = (initial.variation.as_ref()?, end.variation.as_ref()?);
    if end_date <= initial_date {
        return None;
    }
    if now < initial_date {
        return Some(initial_variation.clone());
    }
    let initial_pct = initial.percentage.unwrap_or(0.0) * MULTIPLIER;
    let mut end_pct = end.percentage.unwrap_or(0.0);
    if end_pct == 0.0 || end_pct > 100.0 {
        end_pct = 100.0;
    }
    end_pct *= MULTIPLIER;
    // Go: `Time.Sub` saturates a `Duration` (int64 nanoseconds), then `Seconds()` adds the whole seconds and the rest
    let seconds = |from: i128, to: i128| -> f64 {
        let nanos = i64::try_from(to.saturating_sub(from)).unwrap_or(if to < from {
            i64::MIN
        } else {
            i64::MAX
        });
        f64_of(nanos.saturating_div(1_000_000_000))
            + f64_of(nanos.checked_rem(1_000_000_000).unwrap_or(0)) / 1e9
    };
    let current = if now >= end_date {
        end_pct
    } else {
        let total = seconds(initial_date, end_date);
        let ramp = seconds(initial_date, now) * ((end_pct - initial_pct) / total);
        ramp + initial_pct
    };
    let current = current.clamp(0.0, 100.0 * MULTIPLIER);
    let bucket = hash(flag_key, key, trunc_u32(100.0 * MULTIPLIER));
    Some(if bucket < trunc_u32(current) {
        end_variation.clone()
    } else {
        initial_variation.clone()
    })
}

#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "Go converts int64 to float64 the same way"
)]
const fn f64_of(value: i64) -> f64 {
    value as f64
}

/// Notes whether a rule reached a `segment()` term (the single pass of the rules engine stands for semaphore's first
/// pass: a rule decided before its first segment term makes no lookup and reports no status).
struct Reached<'a> {
    inner: &'a dyn SegmentLookup,
    reached: Cell<bool>,
}

impl SegmentLookup for Reached<'_> {
    fn state(&self, segment: &str, subject: Option<&Value>) -> SegmentState {
        self.reached.set(true);
        self.inner.state(segment, subject)
    }

    fn unconfigured(&self, segment: &str, subject: Option<&Value>) -> bool {
        self.inner.unconfigured(segment, subject)
    }

    fn failed(&self, segment: &str, subject: Option<&Value>) -> bool {
        self.inner.failed(segment, subject)
    }

    fn asked(&self, segment: &str, subject: Option<&Value>) -> bool {
        self.inner.asked(segment, subject)
    }
}

/// What the rules of a flag told while they were evaluated.
#[derive(Default)]
struct Tally {
    status: SegmentStatus,
    failures: Vec<RuleFailure>,
}

fn rule_matches(
    rule: &Rule,
    ctx: &Context,
    inputs: EvalInputs<'_>,
    tally: &mut Tally,
    rule_index: usize,
) -> bool {
    let EvalInputs {
        queries, segments, ..
    } = inputs;
    let Some(text) = rule
        .query
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty())
    else {
        return true;
    };
    let Some(query) = queries.get(text) else {
        return false;
    };
    let eval_ctx = EvalContext::new(&ctx.attributes, &ctx.key, ctx.anonymous);
    let recorder = Reached {
        inner: segments,
        reached: Cell::new(false),
    };
    let result = query.evaluate(&eval_ctx, &recorder);
    let asked = recorder.reached.get()
        && query
            .terms
            .iter()
            .zip(query.subjects(&eval_ctx))
            .any(|(term, subject)| segments.asked(&term.name, subject.as_ref()));
    if asked {
        // every term of a rule that reached one is looked up: one failure makes the status
        let failed = query
            .terms
            .iter()
            .zip(query.subjects(&eval_ctx))
            .any(|(term, subject)| segments.failed(&term.name, subject.as_ref()));
        let stale = !failed
            && query
                .terms
                .iter()
                .zip(query.subjects(&eval_ctx))
                .any(|(term, subject)| segments.stale(&term.name, subject.as_ref()));
        let unconfigured = query
            .terms
            .iter()
            .zip(query.subjects(&eval_ctx))
            .any(|(term, subject)| segments.unconfigured(&term.name, subject.as_ref()));
        let now = if unconfigured {
            SegmentStatus::NotConfigured
        } else if failed {
            SegmentStatus::StoreError
        } else if stale {
            SegmentStatus::Stale
        } else {
            SegmentStatus::Healthy
        };
        tally.status = tally.status.max(now);
    }
    match result {
        Ok(semaffore_rules::Match::Yes) => true,
        Ok(semaffore_rules::Match::Unknown) => {
            rule.on_error == Some(semaffore_config::OnError::Match)
        }
        Ok(semaffore_rules::Match::No) => false,
        Err(error) => {
            tally.failures.push(RuleFailure {
                rule_index,
                limit: error == semaffore_rules::EvalError::JsonLogicLimit,
            });
            false
        }
    }
}

fn rule_variation(rule: &Rule, flag_key: &str, key: &str, now: i128) -> Option<String> {
    if rule.progressive_rollout.is_some() {
        return progressive(rule, flag_key, key, now);
    }
    if let Some(percentages) = rule.percentage.as_ref().filter(|p| !p.is_empty()) {
        return percentage_variation(percentages, flag_key, key).map(str::to_owned);
    }
    rule.variation.clone()
}

/// What an evaluation reads besides the flag and the context: the time, the parsed queries and the segments.
#[derive(Clone, Copy)]
pub struct EvalInputs<'a> {
    clock: &'a dyn Clock,
    queries: &'a Queries,
    segments: &'a dyn SegmentLookup,
}

impl<'a> EvalInputs<'a> {
    /// The clock of the evaluation, the parsed queries of the flags and the segment lookup.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::{Clock, EvalInputs, Queries};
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
    /// let queries = Queries::default();
    /// let inputs = EvalInputs::new(&Epoch, &queries, &NoSegments);
    /// # let _ = inputs;
    /// ```
    #[must_use]
    pub fn new(
        clock: &'a dyn Clock,
        queries: &'a Queries,
        segments: &'a dyn SegmentLookup,
    ) -> Self {
        Self {
            clock,
            queries,
            segments,
        }
    }
}

impl std::fmt::Debug for EvalInputs<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvalInputs").finish_non_exhaustive()
    }
}

/// Evaluate `original` (the flag named `flag_key`) for `ctx`, after the scheduled steps that are due. `inputs` holds
/// the parsed queries of the flag, made when it was loaded.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{Clock, Context, EvalInputs, Queries, Reason, evaluate};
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
/// let flags = Flags::from_yaml(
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
/// let inputs = EvalInputs::new(&Epoch, &queries, &NoSegments);
/// let outcome = evaluate(&flags.0["banner"], "banner", &context, inputs);
/// assert_eq!(outcome.variation, "new");
/// assert_eq!(outcome.reason, Reason::TargetingMatch);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn evaluate(original: &Flag, flag_key: &str, ctx: &Context, inputs: EvalInputs<'_>) -> Outcome {
    let now = current_date(ctx, inputs.clock);
    let stepped = schedule::with_due_steps(original, now);
    let flag = stepped.as_ref().unwrap_or(original);
    let Some(key) = bucketing_key(original, ctx) else {
        return failed(flag, ErrorCode::TargetingKeyMissing, Vec::new());
    };
    let experiment_over = flag.experimentation.is_some_and(|e| {
        e.start.is_some_and(|s| now < s.unix_nanos())
            || e.end.is_some_and(|end| now > end.unix_nanos())
    });
    let static_flag = original.experimentation.is_none()
        && original
            .scheduled_rollout
            .as_ref()
            .is_none_or(Vec::is_empty);
    if flag.disable.unwrap_or(false) || experiment_over {
        return disabled(flag, static_flag);
    }
    let rules = flag.targeting.as_deref().unwrap_or(&[]);
    let mut tally = Tally::default();
    let mut chosen: Option<(String, Reason, Option<String>, bool)> = None;
    for (rule_index, rule) in rules.iter().enumerate() {
        if key.is_empty() && rule_requires_bucketing(rule) {
            return failed(flag, ErrorCode::FlagConfig, tally.failures);
        }
        if rule.disable.unwrap_or(false) || !rule_matches(rule, ctx, inputs, &mut tally, rule_index)
        {
            continue;
        }
        let Some(variation) = rule_variation(rule, flag_key, key, now) else {
            return failed(flag, ErrorCode::FlagConfig, tally.failures);
        };
        let reason = if is_dynamic(rule) {
            Reason::TargetingMatchSplit
        } else {
            Reason::TargetingMatch
        };
        chosen = Some((
            variation,
            reason,
            rule.name.clone(),
            rule.progressive_rollout.is_none() && static_flag,
        ));
        break;
    }
    let (variation, reason, rule_name, cacheable) = if let Some(found) = chosen {
        found
    } else {
        {
            let Some(default) = flag.default_rule.as_ref() else {
                return failed(flag, ErrorCode::FlagConfig, tally.failures);
            };
            if key.is_empty() && rule_requires_bucketing(default) {
                return failed(flag, ErrorCode::FlagConfig, tally.failures);
            }
            let Some(variation) = rule_variation(default, flag_key, key, now) else {
                return failed(flag, ErrorCode::FlagConfig, tally.failures);
            };
            let reason = if is_dynamic(default) {
                Reason::Split
            } else if rules.is_empty() {
                Reason::Static
            } else {
                Reason::Default
            };
            (
                variation,
                reason,
                None,
                default.progressive_rollout.is_none() && static_flag,
            )
        }
    };
    let values: BTreeMap<&String, Option<Value>> = flag
        .variations
        .iter()
        .flatten()
        .map(|(name, value)| (name, serde_json::to_value(value).ok()))
        .collect();
    Outcome {
        rule_failures: tally.failures,
        segment_status: tally.status,
        value: values.get(&variation).cloned().flatten(),
        variation,
        reason,
        error_code: None,
        cacheable: cacheable && tally.status == SegmentStatus::None,
        metadata: flag_metadata(flag, rule_name.as_deref()),
        rule_name,
        track_events: flag.track_events.unwrap_or(true),
        version: flag.version.clone(),
    }
}
