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
    Flag, Flags, ProgressiveRollout, ProgressiveRolloutStep, Rule, SpanHeaderError,
    check_span_header,
};
use semaffore_rules::{EvalContext, JsonLogicError, ParseError, Query};
use serde_json::Map;
use serde_norway::Value;
use thiserror::Error;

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

/// Validate every flag of a file; the findings are sorted by flag key, then in the order of semaphore's checks.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{FindingKind, validate_flags};
///
/// let valid = Flags::from_yaml("f: {variations: {a: 1}, defaultRule: {variation: a}}")?;
/// assert!(validate_flags(&valid).is_empty());
///
/// let missing_default = Flags::from_yaml("f: {variations: {a: 1}}")?;
/// let findings = validate_flags(&missing_default);
/// assert_eq!(findings.len(), 1);
/// assert_eq!(findings[0].kind, FindingKind::MissingDefaultRule);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn validate_flags(flags: &Flags) -> Vec<FlagFinding> {
    let mut out = Vec::new();
    for (key, flag) in &flags.0 {
        for (path, kind) in validate_flag(flag) {
            out.push(FlagFinding {
                flag: key.clone(),
                path,
                kind,
            });
        }
    }
    out
}

/// What the loader runs on a flag file.
///
/// The checks of the flag model ([`validate_flags`]) and the checks of `flagspec.ValidateFlags` on the scheduled steps
/// of each flag, which the flag model does not make.
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::validate_flag_file;
///
/// let flags = Flags::from_yaml("f: {variations: {a: 1}, defaultRule: {variation: a}}")?;
/// assert!(validate_flag_file(&flags).is_empty());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn validate_flag_file(flags: &Flags) -> Vec<FlagFinding> {
    let mut out = Vec::new();
    for (key, flag) in &flags.0 {
        let mut found = validate_flag(flag);
        if let Some(variations) = flag.variations.as_ref().filter(|v| !v.is_empty()) {
            check_steps(flag, variations, &mut found);
        }
        for (path, kind) in found {
            out.push(FlagFinding {
                flag: key.clone(),
                path,
                kind,
            });
        }
    }
    out
}

type Found = Vec<(String, FindingKind)>;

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

fn check_finite(flag: &Flag, found: &mut Found) {
    for value in flag.metadata.iter().flat_map(BTreeMap::values) {
        if let Some(kind) = servable(value) {
            found.push(("metadata".to_owned(), kind));
        }
    }
    let rules = flag
        .targeting
        .iter()
        .flatten()
        .chain(flag.default_rule.iter());
    for rule in rules {
        if let Some(kind) = percentage_finite(rule) {
            found.push(("rules".to_owned(), kind));
        }
    }
    for (i, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        let path = format!("scheduledRollout[{i}]");
        for value in step.metadata.iter().flat_map(BTreeMap::values) {
            if let Some(kind) = servable(value) {
                found.push((path.clone(), kind));
            }
        }
        for value in step.variations.iter().flat_map(BTreeMap::values) {
            if let Some(kind) = servable(value) {
                found.push((path.clone(), kind));
            }
        }
        for rule in step
            .targeting
            .iter()
            .flatten()
            .chain(step.default_rule.iter())
        {
            if let Some(kind) = percentage_finite(rule) {
                found.push((path.clone(), kind));
            }
        }
    }
}

fn check_variations(variations: &BTreeMap<String, Value>, found: &mut Found) {
    let mut expected: Option<&'static str> = None;
    for (name, value) in variations {
        if matches!(value, Value::Null) {
            found.push((
                "variations".to_owned(),
                FindingKind::NilVariationValue(name.clone()),
            ));
            return;
        }
        if let Some(kind) = servable(value) {
            found.push((format!("variations.{name}"), kind));
            return;
        }
        let current = type_name(value);
        match expected {
            None => expected = Some(current),
            Some(first) if first != current => {
                found.push(("variations".to_owned(), FindingKind::VariationTypeMismatch));
                return;
            }
            Some(_) => {}
        }
    }
}

fn check_percentages(
    rule: &Rule,
    variations: &BTreeMap<String, Value>,
    path: &str,
    found: &mut Found,
) {
    let Some(percentages) = &rule.percentage else {
        return;
    };
    if percentages.is_empty() {
        found.push((path.to_owned(), FindingKind::PercentagesEmpty));
        return;
    }
    let mut sum = 0.0_f64;
    for (name, share) in percentages {
        if *share < 0.0 || !share.is_finite() {
            found.push((
                path.to_owned(),
                FindingKind::InvalidPercentage(format!(
                    "variation {name} has a negative or non-finite percentage"
                )),
            ));
            return;
        }
        sum += share;
        if !variations.contains_key(name) {
            found.push((
                path.to_owned(),
                FindingKind::PercentageVariationUnknown(name.clone()),
            ));
            return;
        }
    }
    if sum == 0.0 {
        found.push((path.to_owned(), FindingKind::PercentageSumZero));
    } else if sum * PERCENTAGE_MULTIPLIER > U32_MAX {
        found.push((path.to_owned(), FindingKind::PercentageSumTooLarge(sum)));
    }
}

fn check_progressive(
    rule: &Rule,
    variations: &BTreeMap<String, Value>,
    path: &str,
    found: &mut Found,
) {
    let Some(rollout) = &rule.progressive_rollout else {
        return;
    };
    let (Some(initial), Some(end)) = (&rollout.initial, &rollout.end) else {
        found.push((path.to_owned(), FindingKind::ProgressiveStepsRequired));
        return;
    };
    for step in [initial, end] {
        if step.date.is_none() {
            found.push((path.to_owned(), FindingKind::ProgressiveDateRequired));
            return;
        }
        if step.variation.is_none() {
            found.push((path.to_owned(), FindingKind::ProgressiveVariationRequired));
            return;
        }
    }
    let initial_pct = initial.percentage.unwrap_or(0.0);
    if initial_pct < 0.0 || !initial_pct.is_finite() {
        found.push((
            path.to_owned(),
            FindingKind::InvalidPercentage("initial step percentage".to_owned()),
        ));
        return;
    }
    if initial_pct > MAX_PROGRESSIVE_PERCENTAGE {
        found.push((
            path.to_owned(),
            FindingKind::InvalidPercentage("initial step percentage is above 100".to_owned()),
        ));
        return;
    }
    let end_pct = end.percentage.unwrap_or(0.0);
    if end_pct < 0.0 || !end_pct.is_finite() {
        found.push((
            path.to_owned(),
            FindingKind::InvalidPercentage("end step percentage".to_owned()),
        ));
        return;
    }
    if end_pct < initial_pct {
        found.push((path.to_owned(), FindingKind::RolloutInitialNotLowerThanEnd));
        return;
    }
    let end_variation = end.variation.clone().unwrap_or_default();
    if !variations.contains_key(&end_variation) {
        found.push((
            path.to_owned(),
            FindingKind::ProgressiveEndVariationUnknown(end_variation),
        ));
        return;
    }
    let initial_variation = initial.variation.clone().unwrap_or_default();
    if !variations.contains_key(&initial_variation) {
        found.push((
            path.to_owned(),
            FindingKind::ProgressiveInitialVariationUnknown(initial_variation),
        ));
    }
}

fn check_query(rule: &Rule, is_default: bool, path: &str, found: &mut Found) -> bool {
    if is_default {
        if let Some(text) = rule.query.as_deref().map(str::trim) {
            let has_segment = match Query::parse_rule(text) {
                Ok(query) => !query.terms.is_empty(),
                Err(_) => text.contains("segment") || text.contains("inSegment"),
            };
            if has_segment {
                found.push((path.to_owned(), FindingKind::SegmentInDefaultRule));
            }
        }
        return true;
    }
    let Some(text) = rule.query.as_deref() else {
        found.push((path.to_owned(), FindingKind::MissingQuery));
        return false;
    };
    let trimmed = text.trim();
    match Query::parse_rule(trimmed) {
        Err(ParseError::JsonLogic(JsonLogicError::Invalid)) => {
            found.push((path.to_owned(), FindingKind::InvalidJsonLogic));
            false
        }
        Err(error) => {
            found.push((
                path.to_owned(),
                FindingKind::InvalidQuery(error.to_string()),
            ));
            false
        }
        Ok(query) => {
            if query.terms.is_empty() {
                let attributes = Map::new();
                if let Err(error) = query.matches(&EvalContext::new(&attributes, "", false)) {
                    found.push((
                        path.to_owned(),
                        FindingKind::InvalidQuery(error.to_string()),
                    ));
                    return false;
                }
            }
            true
        }
    }
}

fn check_rule(
    rule: &Rule,
    is_default: bool,
    variations: &BTreeMap<String, Value>,
    path: &str,
    found: &mut Found,
) {
    if !is_default && rule.disable == Some(true) {
        return;
    }
    if rule.percentage.is_none() && rule.progressive_rollout.is_none() && rule.variation.is_none() {
        found.push((path.to_owned(), FindingKind::ImpossibleToReturnValue));
        return;
    }
    let before = found.len();
    check_query(rule, is_default, path, found);
    if found.len() > before {
        return;
    }
    check_percentages(rule, variations, path, found);
    check_progressive(rule, variations, path, found);
    let simple = rule.percentage.is_none() && rule.progressive_rollout.is_none();
    let unknown = rule
        .variation
        .as_ref()
        .filter(|name| !variations.contains_key(*name));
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
fn check_scheduled(flag: &Flag, variations: &BTreeMap<String, Value>, found: &mut Found) {
    let Some(steps) = flag.scheduled_rollout.as_deref() else {
        return;
    };
    let mut order: Vec<usize> = (0..steps.len())
        .filter(|i| steps.get(*i).is_some_and(|s| s.date.is_some()))
        .collect();
    order.sort_by_key(|i| {
        steps
            .get(*i)
            .and_then(|s| s.date)
            .map(semaffore_config::UtcTime::unix_nanos)
    });
    let mut merged = flag.clone();
    let mut touched_names: Vec<String> = Vec::new();
    let (mut touched_default, mut touched_unnamed) = (false, false);
    for (pos, &index) in order.iter().enumerate() {
        let Some(step) = steps.get(index) else {
            continue;
        };
        crate::schedule::apply_step(&mut merged, step);
        if step
            .default_rule
            .as_ref()
            .is_some_and(|r| r.progressive_rollout.is_some())
        {
            touched_default = true;
        }
        for rule in step.targeting.iter().flatten() {
            match rule.name.as_deref().filter(|n| !n.is_empty()) {
                Some(name) => touched_names.push(name.to_owned()),
                None => touched_unnamed = true,
            }
        }
        let next_same_date = order
            .get(pos.saturating_add(1))
            .and_then(|n| steps.get(*n))
            .is_some_and(|n| n.date == step.date);
        if next_same_date {
            continue;
        }
        let path = format!("scheduledRollout[{index}]");
        let mut judged = Found::new();
        if let (true, Some(rule)) = (touched_default, &merged.default_rule) {
            check_rollout_complete(rule, variations, "defaultRule", &mut judged);
        }
        for rule in merged.targeting.iter().flatten() {
            let touched = rule
                .name
                .as_deref()
                .filter(|n| !n.is_empty())
                .map_or(touched_unnamed, |n| touched_names.iter().any(|t| t == n));
            if rule.disable != Some(true) && touched {
                check_rollout_complete(rule, variations, "targeting", &mut judged);
            }
        }
        if let Some((_, kind)) = judged.into_iter().next() {
            found.push((path, kind));
            return;
        }
    }
}

fn check_rollout_complete(
    rule: &Rule,
    variations: &BTreeMap<String, Value>,
    path: &str,
    found: &mut Found,
) {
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
fn check_steps(flag: &Flag, flag_variations: &BTreeMap<String, Value>, found: &mut Found) {
    for (index, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        let path = format!("scheduledRollout[{index}]");
        let own = step.variations.as_ref().filter(|v| !v.is_empty());
        if let Some(variations) = own {
            let mut judged = Found::new();
            check_variations(variations, &mut judged);
            found.extend(judged.into_iter().map(|(_, kind)| (path.clone(), kind)));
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
                .filter(|name| !variations.contains_key(*name));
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
    variations: &BTreeMap<String, Value>,
    path: &str,
    found: &mut Found,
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
            .filter(|n| !variations.contains_key(*n))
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
fn check_span_attributes(flag: &Flag, found: &mut Found) {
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

fn validate_flag(flag: &Flag) -> Found {
    let mut found = Found::new();
    let empty = BTreeMap::new();
    let variations = flag.variations.as_ref().unwrap_or(&empty);
    if variations.is_empty() {
        found.push(("variations".to_owned(), FindingKind::NoVariations));
        return found;
    }
    check_variations(variations, &mut found);
    if !found.is_empty() {
        return found;
    }
    check_finite(flag, &mut found);
    if !found.is_empty() {
        return found;
    }
    let Some(default) = &flag.default_rule else {
        found.push(("defaultRule".to_owned(), FindingKind::MissingDefaultRule));
        return found;
    };
    check_span_attributes(flag, &mut found);
    if !found.is_empty() {
        return found;
    }
    check_rule(default, true, variations, "defaultRule", &mut found);
    let mut names: Vec<&str> = Vec::new();
    for (i, rule) in flag.targeting.iter().flatten().enumerate() {
        let path = format!("targeting[{i}]");
        check_rule(rule, false, variations, &path, &mut found);
        if let Some(name) = rule.name.as_deref().filter(|n| !n.is_empty()) {
            if names.contains(&name) {
                found.push((path, FindingKind::DuplicatedRuleName(name.to_owned())));
            } else {
                names.push(name);
            }
        }
    }
    check_scheduled(flag, variations, &mut found);
    found
}
