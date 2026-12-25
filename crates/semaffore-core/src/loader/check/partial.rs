//! The flag check of flags that were read without some of their values: a finding that a refused value alone would make
//! is not one of the file, and every other one is told.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use semaffore_eval::{FindingKind, FlagFinding};

/// The lists whose elements a finding names by their place.
const LISTS: [&str; 2] = ["targeting", "scheduledRollout"];

/// The key paths of the values that `faults` tell as not read.
pub(super) fn lost(faults: &[String]) -> Vec<String> {
    faults
        .iter()
        // of a repeated key, the first is read
        .filter(|fault| !fault.contains("the key is written twice"))
        .filter_map(|fault| fault.split_once(": "))
        .map(|(path, _)| path.to_owned())
        .collect()
}

/// The paths of `lost` below the flag `name`: they stand together in the order of the set. A path of another flag of
/// `flags` whose name starts with this one and a dot is not one of them.
fn below<'a, T>(
    lost: &'a BTreeSet<String>,
    name: &str,
    flags: &BTreeMap<String, T>,
) -> BTreeSet<&'a str> {
    let above = format!("{name}.");
    let longer: Vec<&str> = flags
        .range::<str, _>((Bound::Included(above.as_str()), Bound::Unbounded))
        .map(|(other, _)| other.as_str())
        .take_while(|other| other.starts_with(&above))
        .collect();
    lost.range::<str, _>((Bound::Included(above.as_str()), Bound::Unbounded))
        .take_while(|path| path.starts_with(&above))
        .filter(|path| !longer.iter().any(|other| within(path, other)))
        .filter_map(|path| path.strip_prefix(&above))
        .collect()
}

/// Whether `path` is `part` or stands below it.
fn within(path: &str, part: &str) -> bool {
    path.strip_prefix(part)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
}

/// Whether `finding` is one of the file, given the values that are refused; its path gets the place the file writes.
pub(super) fn stands<T>(
    finding: &mut FlagFinding,
    lost: &BTreeSet<String>,
    flags: &BTreeMap<String, T>,
) -> bool {
    let lost = below(lost, &finding.flag, flags);
    if lost.is_empty() {
        return true;
    }
    finding.path = written_path(&finding.path, &lost);
    let rule = finding.path.as_str();
    // the rule, or one around it, or a value of the rule is refused
    let refused = |fields: &[&str]| {
        lost.iter().any(|path| {
            within(rule, path)
                || path
                    .strip_prefix(rule)
                    .and_then(|rest| rest.strip_prefix('.'))
                    .is_some_and(|rest| fields.iter().any(|field| within(rest, field)))
        })
    };
    let variations = || lost.contains("variations");
    // a variation is declared whatever its value is
    // a scheduled step, or one before it, can declare variations of its own
    let of_step = |path: &str, name: &str| {
        rule.starts_with("scheduledRollout[")
            && path.starts_with("scheduledRollout[")
            && (path.ends_with(".variations") || path.ends_with(&format!(".variations.{name}")))
    };
    let variation = |name: &str| {
        variations()
            || lost.contains(format!("variations.{name}").as_str())
            || lost.iter().any(|path| of_step(path, name))
    };
    let steps = ["initial", "end"].map(|step| format!("{rule}.progressiveRollout.{step}"));
    let step_lost = |field: &str| {
        steps
            .iter()
            .any(|step| lost.contains(format!("{step}.{field}").as_str()))
    };
    match &finding.kind {
        FindingKind::MissingDefaultRule => !lost.iter().any(|path| within(path, "defaultRule")),
        FindingKind::MissingQuery => !refused(&["query"]),
        FindingKind::ImpossibleToReturnValue => {
            !refused(&["variation", "percentage", "progressiveRollout"])
        }
        FindingKind::ProgressiveStepsRequired => !lost.iter().any(|path| {
            within(rule, path)
                || *path == format!("{rule}.progressiveRollout")
                || steps.iter().any(|step| path == step)
        }),
        FindingKind::ProgressiveDateRequired => !lost.iter().any(|path| within(rule, path)),
        FindingKind::ProgressiveVariationRequired => !lost.iter().any(|path| within(rule, path)),
        FindingKind::RolloutInitialNotLowerThanEnd => {
            !step_lost("percentage") && !lost.iter().any(|path| within(rule, path))
        }
        // told at the step, whose rules hold the rollout
        FindingKind::IncompleteMergedRollout => {
            !refused(&["percentage", "progressiveRollout"])
                // a step without a date is left out of the merge
                && !lost
                    .iter()
                    .any(|path| path.starts_with("scheduledRollout[") && path.ends_with("].date"))
                && !lost.iter().any(|path| {
                    within(path, rule)
                        && path
                            .split('.')
                            .any(|part| part == "percentage" || part == "progressiveRollout")
                })
        }
        FindingKind::PercentagesEmpty | FindingKind::PercentageSumZero => {
            !refused(&["percentage", "progressiveRollout"])
        }
        FindingKind::NoVariations => !lost.iter().any(|path| within(path, "variations")),
        FindingKind::InvalidVariation(name)
        | FindingKind::PercentageVariationUnknown(name)
        | FindingKind::ProgressiveEndVariationUnknown(name)
        | FindingKind::ProgressiveInitialVariationUnknown(name) => !variation(name),
        FindingKind::NilVariationValue(_)
        | FindingKind::VariationTypeMismatch
        | FindingKind::NonFiniteNumber
        | FindingKind::NonStringKey
        | FindingKind::SegmentInDefaultRule
        | FindingKind::InvalidQuery(_)
        | FindingKind::InvalidJsonLogic
        | FindingKind::InvalidPercentage(_)
        | FindingKind::PercentageSumTooLarge(_)
        | FindingKind::DuplicatedRuleName(_)
        | FindingKind::SpanHeader(_)
        | FindingKind::SpanMetadataKey
        | FindingKind::StepSpanAttributes => true,
    }
}

/// Takes away, of the findings that a step lacks a date or a variation, one for each step whose value is refused: the
/// reading left that value out, and the file writes it.
pub(super) fn drop_refused_steps(findings: &mut Vec<FlagFinding>, lost: &BTreeSet<String>) {
    for (field, date) in [("date", true), ("variation", false)] {
        let mut spent: BTreeSet<String> = BTreeSet::new();
        findings.retain(|finding| {
            let of_step = matches!(
                (&finding.kind, date),
                (FindingKind::ProgressiveDateRequired, true)
                    | (FindingKind::ProgressiveVariationRequired, false)
            );
            if !of_step {
                return true;
            }
            let rule = format!("{}.{}.progressiveRollout", finding.flag, finding.path);
            let refused = ["initial", "end"]
                .iter()
                .map(|step| format!("{rule}.{step}.{field}"))
                .find(|path| lost.contains(path) && !spent.contains(path));
            refused.is_none_or(|path| !spent.insert(path))
        });
    }
}

/// `path` of a flag read without the refused elements of a list, with the place its element has in the file.
fn written_path(path: &str, lost: &BTreeSet<&str>) -> String {
    let element = path.split_once('[').and_then(|(list, rest)| {
        let (at, tail) = rest.split_once(']')?;
        Some((list, at.parse::<usize>().ok()?, tail))
    });
    let Some((field, place, tail)) = element.filter(|(field, ..)| LISTS.contains(field)) else {
        return path.to_owned();
    };
    let gone = |index: &usize| lost.contains(format!("{field}[{index}]").as_str());
    let written = (0..)
        .filter(|index| !gone(index))
        .nth(place)
        .unwrap_or(place);
    format!("{field}[{written}]{tail}")
}
