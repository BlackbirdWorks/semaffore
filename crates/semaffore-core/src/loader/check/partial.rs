//! The flag check of flags that were read without some of their values: a finding that a refused value alone would make
//! is not one of the file, and every other one is told.

use std::collections::BTreeSet;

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

/// The paths of `lost` below the flag `name`.
fn below<'a>(lost: &'a [String], name: &'a str) -> impl Iterator<Item = &'a str> {
    lost.iter()
        .filter_map(move |path| path.strip_prefix(name)?.strip_prefix('.'))
}

/// Whether `path` is `part` or stands below it.
fn within(path: &str, part: &str) -> bool {
    path.strip_prefix(part)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
}

/// Whether `finding` is one of the file, given the values that are refused; its path gets the place the file writes.
pub(super) fn stands(finding: &mut FlagFinding, lost: &[String]) -> bool {
    let lost: BTreeSet<&str> = below(lost, &finding.flag).collect();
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
    let variations = || lost.iter().any(|path| within(path, "variations"));
    match &finding.kind {
        FindingKind::MissingDefaultRule => !lost.iter().any(|path| within(path, "defaultRule")),
        FindingKind::MissingQuery => !refused(&["query"]),
        FindingKind::ImpossibleToReturnValue => {
            !refused(&["variation", "percentage", "progressiveRollout"])
        }
        FindingKind::ProgressiveStepsRequired
        | FindingKind::ProgressiveDateRequired
        | FindingKind::ProgressiveVariationRequired
        | FindingKind::RolloutInitialNotLowerThanEnd
        | FindingKind::IncompleteMergedRollout
        | FindingKind::PercentagesEmpty
        | FindingKind::PercentageSumZero => !refused(&["percentage", "progressiveRollout"]),
        FindingKind::NoVariations
        | FindingKind::InvalidVariation(_)
        | FindingKind::PercentageVariationUnknown(_)
        | FindingKind::ProgressiveEndVariationUnknown(_)
        | FindingKind::ProgressiveInitialVariationUnknown(_) => !variations(),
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
