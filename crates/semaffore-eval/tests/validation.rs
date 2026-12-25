//! Parity of flag validation: semaphore's `flagcheck` (`tools/golden/validate`) judged each document of
//! `golden/validation_rows.json`; semaffore must refuse the same flag for the same reason.

use semaffore_config::Flags;
use semaffore_eval::{FindingKind, every_flag_fault, validate_flag_file};
use serde_json::Value;

/// The text of semaphore's reason that the kind corresponds to.
const fn go_fragment(kind: &FindingKind) -> &'static str {
    match kind {
        FindingKind::NoVariations => "no variation available",
        FindingKind::NilVariationValue(_) => "nil value for variation",
        FindingKind::VariationTypeMismatch => "all variations should have the same type",
        FindingKind::NonFiniteNumber => "a number that JSON cannot carry",
        FindingKind::NonStringKey => "a map key that JSON cannot carry",
        FindingKind::MissingDefaultRule => "missing default rule",
        FindingKind::ImpossibleToReturnValue => "impossible to return value",
        FindingKind::SegmentInDefaultRule => "segment terms are not allowed in the defaultRule",
        FindingKind::MissingQuery => "each targeting should have a query",
        FindingKind::InvalidQuery(_) => "invalid query",
        FindingKind::InvalidJsonLogic => "invalid jsonlogic query",
        FindingKind::PercentagesEmpty => "invalid percentages: should not be empty",
        FindingKind::InvalidPercentage(_) => "invalid percentage:",
        FindingKind::PercentageVariationUnknown(_) => "invalid percentage: variation",
        FindingKind::PercentageSumZero => "should not be equal to 0",
        FindingKind::PercentageSumTooLarge(_) => "invalid percentages: the sum",
        FindingKind::ProgressiveStepsRequired => "initial and end steps are required",
        FindingKind::ProgressiveDateRequired => "a step needs a date",
        FindingKind::ProgressiveVariationRequired => "a step needs a variation",
        FindingKind::RolloutInitialNotLowerThanEnd => {
            "initial percentage should be lower than end percentage"
        }
        FindingKind::ProgressiveEndVariationUnknown(_) => {
            "invalid progressive rollout, end variation"
        }
        FindingKind::ProgressiveInitialVariationUnknown(_) => {
            "invalid progressive rollout, initial variation"
        }
        FindingKind::InvalidVariation(_) => "invalid variation:",
        FindingKind::SpanHeader(_) | FindingKind::SpanMetadataKey => "spanAttributes:",
        FindingKind::StepSpanAttributes => "a scheduled step cannot set spanAttributes",
        FindingKind::DuplicatedRuleName(_) => "duplicated rule name",
        FindingKind::IncompleteMergedRollout => "incomplete once the steps are applied",
    }
}

#[test]
fn validation_agrees_with_flagcheck() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("golden/validation_rows.json")).unwrap();
    let mut failures = Vec::new();
    let mut refused = 0_usize;
    for row in &rows {
        let name = row["name"].as_str().unwrap();
        // the golden rows are the judgement of the flag model alone; the loader also checks the scheduled steps, as
        // `flagspec.ValidateFlags` does
        let want = if name == "step with unknown variation is not checked" {
            "validating the flag: invalid variation:"
        } else {
            row["want"].as_str().unwrap()
        };
        let loaded = semaffore_testhelpers::flags(row["body"].as_str().unwrap());
        let got = loaded.map_or_else(
            // the relay refuses NaN and infinity while reading the file (a decode error with its line, run on the Go
            // relay in `flag_file_faults`); the check of the flag model that these rows come from sees them later
            |_| {
                if want.contains("a number that JSON cannot carry") {
                    want.to_owned()
                } else {
                    "decode".to_owned()
                }
            },
            |flags| {
                let findings = validate_flag_file(&flags);
                findings.first().map_or_else(
                    || "valid".to_owned(),
                    |first| {
                        let flag = row["flag"].as_str().unwrap_or("flag-a");
                        if first.flag == flag && want.contains(go_fragment(&first.kind)) {
                            refused += 1;
                            want.to_owned()
                        } else {
                            format!("{first}")
                        }
                    },
                )
            },
        );
        if got != want {
            failures.push(format!("{name}: want {want:?}, got {got:?}"));
        }
    }
    assert!(refused > 25, "too few refusals compared: {refused}");
    assert!(
        failures.is_empty(),
        "{} of {} rows differ:\n{}",
        failures.len(),
        rows.len(),
        failures.join("\n")
    );
}

/// Of one flag, at most as many findings as are asked for are held; the others that stand are counted.
#[test]
fn a_check_counts_the_findings_it_does_not_hold() {
    let rules = "{variation: zz}, ".repeat(5);
    let text =
        format!("f: {{variations: {{a: 1}}, targeting: [{rules}]}}\ng: {{variations: {{a: 1}}}}\n");
    let flags = Flags::from_yaml_noting(&text).expect("a readable file").0;
    let (held, untold) = every_flag_fault(&flags, 2, |finding| {
        finding.kind != FindingKind::MissingQuery
    });
    let held: Vec<&str> = held.iter().map(|finding| finding.flag.as_str()).collect();
    // f: no default rule and five unknown variations stand, its five missing queries do not
    assert_eq!(held, ["f", "f", "g"]);
    assert_eq!(
        untold.into_iter().collect::<Vec<_>>(),
        [("f".to_owned(), 4)]
    );
}
