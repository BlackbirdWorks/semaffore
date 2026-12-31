//! Validation of flags, ported from semaphore `InternalFlag.IsValid`.
//!
//! It is what `flagcheck` runs on a flag file when it is loaded. Every finding is returned as a typed value; nothing is logged here, so the loader can
//! keep the last good state and report bad configuration once, after the whole read.
//!
//! semaphore stops at the first problem of a flag. Here every problem is listed, in the order of semaphore's checks, so
//! the first finding of a flag is the one semaphore reports. Warnings of semaphore (a rollout that ends before it
//! starts, an experimentation window that ends before it starts) are not findings.

use std::collections::BTreeMap;

use semaffore_config::{
    Flag, Flags, ProgressiveRollout, ProgressiveRolloutStep, Rule, ScheduledStep, SpanHeaderError,
    Variations, check_span_header,
};
use semaffore_rules::jsonlogic::is_json_logic;
use semaffore_rules::{EvalContext, JsonLogicError, ParseError, Query, has_segment_call, str_trim};
use serde_json::Map;
use thiserror::Error;
use yaml_serde::Value;

/// Why a flag is refused.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum FindingKind {
    /// The flag has no variations.
    #[error("no variation available")]
    NoVariations,
    /// A variation has no value.
    #[error("nil value for variation {0}")]
    NilVariationValue(String),
    /// The variations are not all of one type.
    #[error("all variations should have the same type")]
    VariationTypeMismatch,
    /// A number that JSON cannot carry (NaN, infinity).
    #[error("a number that JSON cannot carry (NaN or infinity)")]
    NonFiniteNumber,
    /// A map key that JSON cannot carry.
    #[error("a map key that JSON cannot carry (only a string or an integer can be one)")]
    NonStringKey,
    /// The flag has no default rule.
    #[error("missing default rule")]
    MissingDefaultRule,
    /// The rule has no variation, percentage or progressive rollout.
    #[error("impossible to return value")]
    ImpossibleToReturnValue,
    /// A segment term in the default rule.
    #[error("segment terms are not allowed in the defaultRule")]
    SegmentInDefaultRule,
    /// A targeting rule without a query.
    #[error("each targeting should have a query")]
    MissingQuery,
    /// A query that does not parse, is over a limit, or fails on an empty context.
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    /// A query in JSON Logic that is not valid.
    #[error("invalid jsonlogic query")]
    InvalidJsonLogic,
    /// `percentage` is present and empty.
    #[error("invalid percentages: should not be empty")]
    PercentagesEmpty,
    /// A percentage that is negative or not finite.
    #[error("invalid percentage: {0}")]
    InvalidPercentage(String),
    /// A percentage of a variation that does not exist.
    #[error("invalid percentage: variation {0} does not exist")]
    PercentageVariationUnknown(String),
    /// The percentages sum to zero.
    #[error("invalid percentages: should not be equal to 0")]
    PercentageSumZero,
    /// The scaled sum of the percentages does not fit 32 bits.
    #[error("invalid percentages: the sum ({0}) is too large")]
    PercentageSumTooLarge(f64),
    /// A progressive rollout without both steps.
    #[error("invalid progressive rollout, initial and end steps are required")]
    ProgressiveStepsRequired,
    /// A step of a progressive rollout has no date (a null one is none).
    #[error("invalid progressive rollout, a step needs a date")]
    ProgressiveDateRequired,
    /// A step of a progressive rollout has no variation.
    #[error("invalid progressive rollout, a step needs a variation")]
    ProgressiveVariationRequired,
    /// The end percentage is lower than the initial one.
    #[error("invalid progressive rollout, initial percentage should be lower than end percentage")]
    RolloutInitialNotLowerThanEnd,
    /// The end variation of a progressive rollout does not exist.
    #[error("invalid progressive rollout, end variation {0} does not exist")]
    ProgressiveEndVariationUnknown(String),
    /// The initial variation of a progressive rollout does not exist.
    #[error("invalid progressive rollout, initial variation {0} does not exist")]
    ProgressiveInitialVariationUnknown(String),
    /// A rule names a variation that does not exist.
    #[error("invalid variation: {0} does not exist")]
    InvalidVariation(String),
    /// Two rules have one name.
    #[error("duplicated rule name: {0}")]
    DuplicatedRuleName(String),
    /// A request header of `spanAttributes` that can never go on a span.
    #[error("spanAttributes: {0}")]
    SpanHeader(SpanHeaderError),
    /// An empty metadata key in `spanAttributes`.
    #[error("spanAttributes: a metadata key can not be empty")]
    SpanMetadataKey,
    /// A scheduled step with a `spanAttributes` block.
    #[error("a scheduled step cannot set spanAttributes")]
    StepSpanAttributes,
    /// A scheduled step leaves a progressive rollout that cannot be evaluated.
    #[error("the progressive rollout is incomplete once the steps are applied")]
    IncompleteMergedRollout,
}

/// One problem of one flag.
#[derive(Debug, Clone, PartialEq, Error)]
#[error("flag {flag}: {path}: {kind}")]
pub struct FlagFinding {
    /// Flag key.
    pub flag: String,
    /// Where: `variations`, `defaultRule`, `targeting[2]`, `scheduledRollout[0]`, ...
    pub path: String,
    /// What.
    pub kind: FindingKind,
}

const PERCENTAGE_MULTIPLIER: f64 = 1000.0;
const U32_MAX: f64 = 4_294_967_295.0;
const MAX_PROGRESSIVE_PERCENTAGE: f64 = 100.0;

/// Validate every flag of a file, as the loader does; the findings are sorted by flag key, then in the order of
/// semaphore's checks.
///
/// The checks of the flag model and the checks of `flagspec.ValidateFlags` on the scheduled steps of each flag, which
/// the flag model does not make.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{FindingKind, validate_flag_file};
///
/// let valid = Flags::from_yaml_noting("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// assert!(validate_flag_file(&valid).is_empty());
///
/// let missing_default = Flags::from_yaml_noting("f: {variations: {a: 1}}")?.0;
/// let findings = validate_flag_file(&missing_default);
/// assert_eq!(findings.len(), 1);
/// assert_eq!(findings[0].kind, FindingKind::MissingDefaultRule);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn validate_flag_file(flags: &Flags) -> Vec<FlagFinding> {
    judged(flags, false, usize::MAX, |_| true).0
}

/// Every problem of every flag, for a check: the findings that `stands` keeps, which may give one another place,
/// at most `most` of one flag, and how many more each flag has.
///
/// What [`validate_flag_file`] stops a flag at (no variation, a broken
/// variation, no default rule, the first fault of a rule) hides nothing here, so no problem shows only after another is
/// mended. The findings of a flag begin with its first one of [`validate_flag_file`]. The merged scheduled rollouts of
/// one flag can make findings by the square of its steps, so only those told are held.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{every_flag_fault, validate_flag_file};
///
/// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}, targeting: [{variation: a}]}")?.0;
/// assert_eq!(validate_flag_file(&flags).len(), 1);
/// let (held, untold) = every_flag_fault(&flags, 1, |_| true);
/// assert_eq!((held.len(), untold.get("f")), (1, Some(&1)));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn every_flag_fault(
    flags: &Flags,
    most: usize,
    stands: impl FnMut(&mut FlagFinding) -> bool,
) -> (Vec<FlagFinding>, BTreeMap<String, usize>) {
    judged(flags, true, most, stands)
}

fn judged(
    flags: &Flags,
    every: bool,
    most: usize,
    mut stands: impl FnMut(&mut FlagFinding) -> bool,
) -> (Vec<FlagFinding>, BTreeMap<String, usize>) {
    let mut out = Vec::new();
    let mut untold = BTreeMap::new();
    let none = Variations::default();
    for (key, flag) in &flags.0 {
        let variations = flag.variations().filter(|v| !v.is_empty());
        let mut held = 0_usize;
        let mut take = |path, kind| {
            // without a variation every name is unknown: the one fault says it
            if variations.is_none() && names_a_variation(&kind) {
                return;
            }
            let mut finding = FlagFinding {
                flag: key.clone(),
                path,
                kind,
            };
            if !stands(&mut finding) {
                return;
            }
            if held < most {
                held = held.saturating_add(1);
                out.push(finding);
            } else {
                let more: &mut usize = untold.entry(finding.flag).or_default();
                *more = more.saturating_add(1);
            }
        };
        let mut found = Found::new(every, &mut take);
        validate_flag(flag, &mut found);
        if every || variations.is_some() {
            check_steps(flag, variations.unwrap_or(&none), &mut found);
        }
    }
    (out, untold)
}

/// What is found of one flag, each finding given to `take` as it is made. A load stops a part at its first fault; a
/// check (`every`) goes on.
struct Found<'a> {
    count: usize,
    every: bool,
    take: &'a mut dyn FnMut(String, FindingKind),
}

impl<'a> Found<'a> {
    fn new(every: bool, take: &'a mut dyn FnMut(String, FindingKind)) -> Self {
        Self {
            count: 0,
            every,
            take,
        }
    }

    fn push(&mut self, (path, kind): (String, FindingKind)) {
        self.count = self.count.saturating_add(1);
        (self.take)(path, kind);
    }

    const fn len(&self) -> usize {
        self.count
    }

    /// Is the part that found more than `before` ends at it?
    const fn stops(&self, before: usize) -> bool {
        !self.every && self.count > before
    }
}

const fn names_a_variation(kind: &FindingKind) -> bool {
    matches!(
        kind,
        FindingKind::InvalidVariation(_)
            | FindingKind::PercentageVariationUnknown(_)
            | FindingKind::ProgressiveEndVariationUnknown(_)
            | FindingKind::ProgressiveInitialVariationUnknown(_)
    )
}

const fn type_name(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "string",
        Value::Number(_) => "number",
        Value::Bool(_) => "bool",
        Value::Sequence(_) => "array",
        Value::Mapping(_) => "object",
        Value::Null | Value::Tagged(_) => "",
    }
}

fn servable(value: &Value) -> Option<FindingKind> {
    match value {
        Value::Number(n) if n.as_f64().is_some_and(|f| !f.is_finite()) => {
            Some(FindingKind::NonFiniteNumber)
        }
        Value::Sequence(items) => items.iter().find_map(servable),
        Value::Mapping(map) => map.iter().find_map(|(key, item)| {
            if matches!(key, Value::Null | Value::Bool(_) | Value::Sequence(_) | Value::Mapping(_))
                || matches!(key, Value::Number(n) if n.as_f64().is_some_and(|_| !n.is_i64() && !n.is_u64()))
            {
                return Some(FindingKind::NonStringKey);
            }
            servable(item)
        }),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Tagged(_) => {
            None
        }
    }
}

fn percentage_finite(rule: &Rule) -> Option<FindingKind> {
    let bad = |p: f64| !p.is_finite();
    if rule.percentage.iter().flatten().any(|(_, p)| bad(*p)) {
        return Some(FindingKind::NonFiniteNumber);
    }
    let rollout = rule.progressive_rollout.as_ref()?;
    [rollout.initial.as_ref(), rollout.end.as_ref()]
        .into_iter()
        .flatten()
        .filter_map(|s| s.percentage)
        .any(bad)
        .then_some(FindingKind::NonFiniteNumber)
}

fn check_finite(flag: &Flag, found: &mut Found<'_>) {
    let metadata = flag
        .metadata
        .iter()
        .flat_map(semaffore_config::Metadata::values);
    check_values(metadata, "metadata", found);
    let rules = flag
        .targeting
        .iter()
        .flatten()
        .chain(flag.default_rule.iter());
    check_rule_numbers(rules, "rules", found);
    for (i, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        check_step_finite(i, step, found);
    }
}

/// A finding at `path` for every value that JSON cannot carry.
fn check_values<'v>(values: impl Iterator<Item = &'v Value>, path: &str, found: &mut Found<'_>) {
    for kind in values.filter_map(servable) {
        found.push((path.to_owned(), kind));
    }
}

/// A finding at `path` for every rule with a percentage that is not finite.
fn check_rule_numbers<'r>(
    rules: impl Iterator<Item = &'r Rule>,
    path: &str,
    found: &mut Found<'_>,
) {
    for kind in rules.filter_map(percentage_finite) {
        found.push((path.to_owned(), kind));
    }
}

fn check_step_finite(index: usize, step: &ScheduledStep, found: &mut Found<'_>) {
    let path = format!("scheduledRollout[{index}]");
    let metadata = step
        .metadata
        .iter()
        .flat_map(semaffore_config::Metadata::values);
    check_values(metadata, &path, found);
    let variations = step.variations.iter().flat_map(Variations::values);
    check_values(variations, &path, found);
    let rules = step
        .targeting
        .iter()
        .flatten()
        .chain(step.default_rule.iter());
    check_rule_numbers(rules, &path, found);
}

fn check_variations(variations: &Variations, found: &mut Found<'_>) {
    let mut expected: Option<&'static str> = None;
    let mut mismatched = false;
    for (name, value) in variations.iter() {
        if let Some(fault) = value_fault(name, value) {
            found.push(fault);
            if found.every {
                continue;
            }
            return;
        }
        let current = type_name(value);
        if *expected.get_or_insert(current) != current && !mismatched {
            mismatched = true;
            found.push(("variations".to_owned(), FindingKind::VariationTypeMismatch));
            if !found.every {
                return;
            }
        }
    }
}

/// Why the value of the variation `name` cannot be served, and where.
fn value_fault(name: &str, value: &Value) -> Option<(String, FindingKind)> {
    if matches!(value, Value::Null) {
        let kind = FindingKind::NilVariationValue(name.to_owned());
        return Some(("variations".to_owned(), kind));
    }
    servable(value).map(|kind| (format!("variations.{name}"), kind))
}

fn check_percentages(rule: &Rule, variations: &Variations, path: &str, found: &mut Found<'_>) {
    let Some(percentages) = &rule.percentage else {
        return;
    };
    if percentages.is_empty() {
        found.push((path.to_owned(), FindingKind::PercentagesEmpty));
        return;
    }
    let mut refused_share = false;
    let mut sum = 0.0_f64;
    for (name, share) in percentages {
        if *share < 0.0 || !share.is_finite() {
            refused_share = true;
            found.push((
                path.to_owned(),
                FindingKind::InvalidPercentage(format!(
                    "variation {name} has a negative or non-finite percentage"
                )),
            ));
            if !found.every {
                return;
            }
        }
        sum += share;
        if !variations.contains_key(name) {
            found.push((
                path.to_owned(),
                FindingKind::PercentageVariationUnknown(name.clone()),
            ));
            if found.every {
                continue;
            }
            return;
        }
    }
    // of shares that are refused, no sum is told
    if refused_share {
        return;
    }
    check_sum(sum, path, found);
}

/// The sum of shares that are each accepted.
fn check_sum(sum: f64, path: &str, found: &mut Found<'_>) {
    if sum == 0.0 {
        found.push((path.to_owned(), FindingKind::PercentageSumZero));
    } else if sum * PERCENTAGE_MULTIPLIER > U32_MAX {
        found.push((path.to_owned(), FindingKind::PercentageSumTooLarge(sum)));
    }
}

fn check_progressive(rule: &Rule, variations: &Variations, path: &str, found: &mut Found<'_>) {
    let Some(rollout) = &rule.progressive_rollout else {
        return;
    };
    let (initial, end) = (rollout.initial.as_ref(), rollout.end.as_ref());
    let both = initial.is_some() && end.is_some();
    if !both {
        found.push((path.to_owned(), FindingKind::ProgressiveStepsRequired));
        // a check judges the step that is there as well
        if !found.every {
            return;
        }
    }
    // a load tells the first of them
    let most = if found.every { usize::MAX } else { 1 };
    let mut tell = |kind| found.push((path.to_owned(), kind));
    let mut faults = Vec::new();
    for step in [initial, end].into_iter().flatten() {
        if step.date.is_none() {
            faults.push(FindingKind::ProgressiveDateRequired);
        }
        if step.variation.is_none() {
            faults.push(FindingKind::ProgressiveVariationRequired);
        }
    }
    check_step_shares(initial, end, &mut faults);
    let unknown = |step: &ProgressiveRolloutStep| {
        step.variation
            .clone()
            .filter(|name| !variations.contains_key(name))
    };
    faults.extend(
        end.and_then(unknown)
            .map(FindingKind::ProgressiveEndVariationUnknown),
    );
    faults.extend(
        initial
            .and_then(unknown)
            .map(FindingKind::ProgressiveInitialVariationUnknown),
    );
    faults.into_iter().take(most).for_each(&mut tell);
}

/// The percentages of the two steps of a progressive rollout, each alone and against each other.
fn check_step_shares(
    initial: Option<&ProgressiveRolloutStep>,
    end: Option<&ProgressiveRolloutStep>,
    faults: &mut Vec<FindingKind>,
) {
    let invalid = |what: &str| FindingKind::InvalidPercentage(what.to_owned());
    let initial_pct = initial.and_then(|step| step.percentage).unwrap_or(0.0);
    let end_pct = end.map_or_else(
        || initial_pct.max(0.0),
        |step| step.percentage.unwrap_or(0.0),
    );
    if initial_pct < 0.0 || !initial_pct.is_finite() {
        faults.push(invalid("initial step percentage"));
    } else if initial_pct > MAX_PROGRESSIVE_PERCENTAGE {
        faults.push(invalid("initial step percentage is above 100"));
    }
    if end_pct < 0.0 || !end_pct.is_finite() {
        faults.push(invalid("end step percentage"));
    } else if end_pct < initial_pct {
        faults.push(FindingKind::RolloutInitialNotLowerThanEnd);
    }
}

fn check_query(rule: &Rule, is_default: bool, path: &str, found: &mut Found<'_>) -> bool {
    if is_default {
        check_default_query(rule, path, found);
        return true;
    }
    let Some(text) = rule.query.as_deref() else {
        found.push((path.to_owned(), FindingKind::MissingQuery));
        return false;
    };
    let Some(kind) = written_query_fault(text.trim()) else {
        return true;
    };
    found.push((path.to_owned(), kind));
    false
}

/// The default rule needs no query, and one that calls a segment is refused.
fn check_default_query(rule: &Rule, path: &str, found: &mut Found<'_>) {
    let Some(text) = rule.query.as_deref().map(str::trim) else {
        return;
    };
    let has_segment = match Query::parse_rule(text) {
        Ok(query) => !query.terms.is_empty(),
        Err(_) => text.contains("segment") || text.contains("inSegment"),
    };
    if has_segment {
        found.push((path.to_owned(), FindingKind::SegmentInDefaultRule));
    }
}

/// Why the query of a targeting rule is refused: it does not parse, or it cannot be run.
fn written_query_fault(text: &str) -> Option<FindingKind> {
    match Query::parse_rule(text) {
        Err(ParseError::JsonLogic(JsonLogicError::Invalid)) => Some(FindingKind::InvalidJsonLogic),
        Err(error) => Some(FindingKind::InvalidQuery(error.to_string())),
        Ok(query) if query.terms.is_empty() => {
            let attributes = Map::new();
            query
                .matches(&EvalContext::new(&attributes, "", false))
                .err()
                .map(|error| FindingKind::InvalidQuery(error.to_string()))
        }
        Ok(_) => None,
    }
}

/// semaphore `validateScheduledSegments`: a step replaces the query of a rule when it is due, and nothing else reads it
/// before then. Every rule of every step is read, disabled and undated ones too.
fn check_step_queries(flag: &Flag, found: &mut Found<'_>) {
    for (index, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        let targeting = step.targeting.iter().flatten().map(|rule| (rule, false));
        let default = step.default_rule.iter().map(|rule| (rule, true));
        for (rule, is_default) in targeting.chain(default) {
            let Some(kind) = step_query_fault(rule, is_default) else {
                continue;
            };
            found.push((format!("scheduledRollout[{index}]"), kind));
            if !found.every {
                return;
            }
        }
    }
}

/// semaphore `validateStepSegments`: a step is a partial update, so only a query that calls a segment is checked, and
/// one that opens like JSON Logic and does not decode.
fn step_query_fault(rule: &Rule, is_default: bool) -> Option<FindingKind> {
    let text = rule.query.as_deref()?;
    let logic = is_json_logic(text);
    let opens_like_logic = text
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .starts_with('{');
    if !is_default && !logic && opens_like_logic {
        return Some(FindingKind::InvalidJsonLogic);
    }
    let calls = if logic {
        serde_json::from_str::<serde_json::Value>(text)
            .is_ok_and(|document| has_in_segment(&document))
    } else {
        has_segment_call(&str_trim(text))
    };
    if !calls {
        return None;
    }
    if is_default {
        return Some(FindingKind::SegmentInDefaultRule);
    }
    match Query::parse_rule(text) {
        Ok(_) => None,
        Err(ParseError::JsonLogic(JsonLogicError::Invalid)) => Some(FindingKind::InvalidJsonLogic),
        Err(error) => Some(FindingKind::InvalidQuery(error.to_string())),
    }
}

/// Whether the operation `inSegment` is a key of the document (semaphore `hasInSegment`).
fn has_in_segment(node: &serde_json::Value) -> bool {
    match node {
        serde_json::Value::Object(map) => map
            .iter()
            .any(|(operation, argument)| operation == "inSegment" || has_in_segment(argument)),
        serde_json::Value::Array(items) => items.iter().any(has_in_segment),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => false,
    }
}

fn check_rule(
    rule: &Rule,
    is_default: bool,
    variations: &Variations,
    path: &str,
    found: &mut Found<'_>,
) {
    if !is_default && rule.disable == Some(true) {
        return;
    }
    if rule.percentage.is_none() && rule.progressive_rollout.is_none() && rule.variation.is_none() {
        found.push((path.to_owned(), FindingKind::ImpossibleToReturnValue));
        if !found.every {
            return;
        }
    }
    let before = found.len();
    check_query(rule, is_default, path, found);
    if found.stops(before) {
        return;
    }
    check_percentages(rule, variations, path, found);
    check_progressive(rule, variations, path, found);
    let simple = rule.percentage.is_none() && rule.progressive_rollout.is_none();
    let unknown = rule
        .variation
        .as_ref()
        .filter(|name| !variations.contains_key(name));
    if let (true, Some(name)) = (simple, unknown) {
        found.push((path.to_owned(), FindingKind::InvalidVariation(name.clone())));
    }
}

fn complete(rollout: &ProgressiveRollout) -> bool {
    let full = |s: &Option<ProgressiveRolloutStep>| {
        s.as_ref()
            .is_some_and(|s| s.date.is_some() && s.variation.is_some())
    };
    full(&rollout.initial) && full(&rollout.end)
}

/// A step may bring half a rollout and complete one that the flag or an earlier step started: the flag is judged as it
/// is once the steps up to each date are merged. Only the rules the steps named are judged.
fn check_scheduled(flag: &Flag, variations: &Variations, found: &mut Found<'_>) {
    let Some(steps) = flag.scheduled_rollout.as_deref() else {
        return;
    };
    let order = dated_steps(steps);
    let mut merged = flag.clone();
    let mut touched = Touched::default();
    for (pos, &index) in order.iter().enumerate() {
        let Some(step) = steps.get(index) else {
            continue;
        };
        crate::schedule::apply_step(&mut merged, step);
        touched.note(step);
        let next_same_date = order
            .get(pos.saturating_add(1))
            .and_then(|n| steps.get(*n))
            .is_some_and(|n| n.date == step.date);
        if next_same_date {
            continue;
        }
        let path = format!("scheduledRollout[{index}]");
        for kind in merged_faults(&merged, variations, &touched, found.every) {
            found.push((path.clone(), kind));
            if !found.every {
                return;
            }
        }
    }
}

/// The places of the steps that have a date, in the order of the dates.
fn dated_steps(steps: &[ScheduledStep]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..steps.len())
        .filter(|i| steps.get(*i).is_some_and(|s| s.date.is_some()))
        .collect();
    order.sort_by_key(|i| {
        steps
            .get(*i)
            .and_then(|s| s.date)
            .map(semaffore_config::UtcTime::unix_nanos)
    });
    order
}

/// The rules that the steps merged so far have named.
#[derive(Default)]
struct Touched {
    names: Vec<String>,
    default: bool,
    unnamed: bool,
}

impl Touched {
    fn note(&mut self, step: &ScheduledStep) {
        if step
            .default_rule
            .as_ref()
            .is_some_and(|r| r.progressive_rollout.is_some())
        {
            self.default = true;
        }
        for rule in step.targeting.iter().flatten() {
            match rule.name.as_deref().filter(|n| !n.is_empty()) {
                Some(name) => self.names.push(name.to_owned()),
                None => self.unnamed = true,
            }
        }
    }

    /// Whether a step named the targeting rule.
    fn covers(&self, rule: &Rule) -> bool {
        rule.name
            .as_deref()
            .filter(|n| !n.is_empty())
            .map_or(self.unnamed, |n| self.names.iter().any(|t| t == n))
    }
}

/// What is wrong with the rollouts of the touched rules of the merged flag.
fn merged_faults(
    merged: &Flag,
    variations: &Variations,
    touched: &Touched,
    every: bool,
) -> Vec<FindingKind> {
    let mut list = Vec::new();
    let mut take = |_, kind| list.push(kind);
    let mut judged = Found::new(every, &mut take);
    if let (true, Some(rule)) = (touched.default, &merged.default_rule) {
        check_rollout_complete(rule, variations, "defaultRule", &mut judged);
    }
    for rule in merged.targeting.iter().flatten() {
        if rule.disable != Some(true) && touched.covers(rule) {
            check_rollout_complete(rule, variations, "targeting", &mut judged);
        }
    }
    list
}

fn check_rollout_complete(rule: &Rule, variations: &Variations, path: &str, found: &mut Found<'_>) {
    let Some(rollout) = &rule.progressive_rollout else {
        return;
    };
    if !complete(rollout) {
        found.push((path.to_owned(), FindingKind::IncompleteMergedRollout));
        return;
    }
    check_progressive(rule, variations, path, found);
}

/// `flagspec.ValidateFlags` on the steps of a flag: the variations of a step that has some of its own are checked like
/// those of the flag, and its rules, which may leave out what the rule they update holds, are checked for what they
/// set, against the variations of the step or else of the flag. A disabled targeting rule is not checked.
fn check_steps(flag: &Flag, flag_variations: &Variations, found: &mut Found<'_>) {
    for (index, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        let path = format!("scheduledRollout[{index}]");
        let own = step.variations.as_ref().filter(|v| !v.is_empty());
        if let Some(variations) = own {
            let mut list = Vec::new();
            let mut take = |_, kind| list.push(kind);
            check_variations(variations, &mut Found::new(found.every, &mut take));
            for kind in list {
                found.push((path.clone(), kind));
            }
        }
        let variations = own.unwrap_or(flag_variations);
        let default = step.default_rule.iter().map(|rule| (rule, true));
        let targeting = step.targeting.iter().flatten().map(|rule| (rule, false));
        for (rule, is_default) in default.chain(targeting) {
            if !is_default && rule.disable == Some(true) {
                continue;
            }
            check_percentages(rule, variations, &path, found);
            check_partial_progressive(rule, variations, &path, found);
            let unknown = rule
                .variation
                .as_ref()
                .filter(|name| !variations.contains_key(name));
            if let (None, None, Some(name)) = (&rule.percentage, &rule.progressive_rollout, unknown)
            {
                found.push((path.clone(), FindingKind::InvalidVariation(name.clone())));
            }
        }
    }
}

/// The progressive rollout of a rule of a step: each half it brings is judged, none is required.
fn check_partial_progressive(
    rule: &Rule,
    variations: &Variations,
    path: &str,
    found: &mut Found<'_>,
) {
    let Some(rollout) = &rule.progressive_rollout else {
        return;
    };
    let halves = [
        (&rollout.initial, true, "initial step percentage"),
        (&rollout.end, false, "end step percentage"),
    ];
    for (half, is_initial, what) in halves {
        let Some(half) = half else { continue };
        if let Some(name) = half
            .variation
            .as_ref()
            .filter(|n| !variations.contains_key(n))
        {
            let kind = if is_initial {
                FindingKind::ProgressiveInitialVariationUnknown(name.clone())
            } else {
                FindingKind::ProgressiveEndVariationUnknown(name.clone())
            };
            found.push((path.to_owned(), kind));
        }
        if half.percentage.is_some_and(|p| p < 0.0 || !p.is_finite()) {
            found.push((
                path.to_owned(),
                FindingKind::InvalidPercentage(what.to_owned()),
            ));
        }
    }
    let both = rollout
        .initial
        .as_ref()
        .and_then(|i| i.percentage)
        .zip(rollout.end.as_ref().and_then(|e| e.percentage));
    if both.is_some_and(|(initial, end)| end < initial) {
        found.push((path.to_owned(), FindingKind::RolloutInitialNotLowerThanEnd));
    }
}

/// The names the operator refuses are not here: semaphore leaves such a flag out later, the file is not refused.
fn check_span_attributes(flag: &Flag, found: &mut Found<'_>) {
    if let Some(lists) = &flag.span_attributes {
        let path = || "spanAttributes".to_owned();
        for name in &lists.request_headers {
            if let Err(err) = check_span_header(name, &[]) {
                found.push((path(), FindingKind::SpanHeader(err)));
            }
        }
        if lists.flag_metadata.iter().any(String::is_empty) {
            found.push((path(), FindingKind::SpanMetadataKey));
        }
    }
    for (i, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        if step.span_attributes.is_some() {
            found.push((
                format!("scheduledRollout[{i}]"),
                FindingKind::StepSpanAttributes,
            ));
        }
    }
}

/// Every targeting rule, and that no name is used twice.
fn check_targeting(flag: &Flag, variations: &Variations, found: &mut Found<'_>) {
    let mut names: Vec<&str> = Vec::new();
    for (i, rule) in flag.targeting.iter().flatten().enumerate() {
        let path = format!("targeting[{i}]");
        check_rule(rule, false, variations, &path, found);
        if let Some(name) = rule.name.as_deref().filter(|n| !n.is_empty()) {
            if names.contains(&name) {
                found.push((path, FindingKind::DuplicatedRuleName(name.to_owned())));
            } else {
                names.push(name);
            }
        }
    }
}

fn validate_flag(flag: &Flag, found: &mut Found<'_>) {
    let empty = Variations::default();
    let variations = flag.variations().unwrap_or(&empty);
    if variations.is_empty() {
        found.push(("variations".to_owned(), FindingKind::NoVariations));
    }
    if found.stops(0) {
        return;
    }
    check_variations(variations, found);
    if found.stops(0) {
        return;
    }
    check_finite(flag, found);
    if found.stops(0) {
        return;
    }
    if flag.default_rule.is_none() {
        found.push(("defaultRule".to_owned(), FindingKind::MissingDefaultRule));
    }
    if found.stops(0) {
        return;
    }
    check_span_attributes(flag, found);
    if found.stops(0) {
        return;
    }
    if let Some(default) = &flag.default_rule {
        check_rule(default, true, variations, "defaultRule", found);
    }
    check_targeting(flag, variations, found);
    let before = found.len();
    check_step_queries(flag, found);
    if found.stops(before) {
        return;
    }
    check_scheduled(flag, variations, found);
}
