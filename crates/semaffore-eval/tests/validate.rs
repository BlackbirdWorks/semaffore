//! Parity of flag validation: semaphore's `flagcheck` (`tools/golden/validate`) judged each document of
//! `fixtures/golden/validation_rows.json`; semaffore must refuse the same flag for the same reason.

use rstest::rstest;
use semaffore_config::{ConfigError, Flags};
use semaffore_eval::FindingKind;
use serde_json::Value;

/// The text of semaphore's reason that the kind corresponds to.
const fn go_fragment(kind: &FindingKind) -> &'static str {
    match kind {
        FindingKind::NoVariations => "no variation available",
        FindingKind::NilVariationValue(_) => "nil value for variation",
        FindingKind::VariationTypeMismatch => "all variations should have the same type",
        FindingKind::NonFiniteNumber => "a number that JSON cannot carry",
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

/// What semaffore must say of a row: the golden rows are the judgement of the flag model alone; the loader also
/// checks the scheduled steps, as `flagspec.ValidateFlags` does. The reader takes NaN and infinity inside a value as
/// null, so the rows that have them differ from the Go relay.
#[cfg(test)]
fn wanted<'a>(row: &'a Value, name: &str) -> &'a str {
    match name {
        "step with unknown variation is not checked" => "validating the flag: invalid variation:",
        "nan variation" => "flag f: variations: nil value for variation a",
        "inf in object variation" | "nan in metadata" => "valid",
        _ => row["want"].as_str().unwrap(),
    }
}

#[rstest]
#[case::validation_rows(include_str!("fixtures/golden/validation_rows.json"))]
fn validation_agrees_with_flagcheck(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    let mut refused = 0_usize;
    for row in &rows {
        let name = row["name"].as_str().unwrap();
        let want = wanted(row, name);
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
                let findings = semaffore_eval::validate_flag_file(&flags);
                findings.first().map_or_else(
                    || "valid".to_owned(),
                    |first| {
                        let flag = row["flag"].as_str().unwrap_or("flag-a");
                        if first.flag == flag && want.contains(go_fragment(&first.kind)) {
                            refused = refused.saturating_add(1);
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

/// Of one flag, at most as many findings as are asked for are held; the others are counted.
#[rstest]
#[case::a_check_counts_the_findings_it_does_not_hold(2, &["f", "f", "g"], &[("f", 9)])]
#[case::every_finding_is_held(11, &["f", "f", "f", "f", "f", "f", "f", "f", "f", "f", "f", "g"], &[])]
#[case::none_is_held_all_are_counted(0, &[], &[("f", 11), ("g", 1)])]
fn every_flag_fault(
    #[case] most: usize,
    #[case] want_held: &[&str],
    #[case] want_untold: &[(&str, usize)],
) {
    let rules = "{variation: zz}, ".repeat(5);
    let text =
        format!("f: {{variations: {{a: 1}}, targeting: [{rules}]}}\ng: {{variations: {{a: 1}}}}\n");
    let flags = Flags::from_yaml_noting(&text).expect("a readable file").0;
    // f: no default rule, five unknown variations and five missing queries
    let (held, untold) = semaffore_eval::every_flag_fault(&flags, most);
    let held: Vec<&str> = held.iter().map(|finding| finding.flag.as_str()).collect();
    let untold: Vec<(&str, usize)> = untold.iter().map(|(flag, n)| (flag.as_str(), *n)).collect();
    assert_eq!(
        (held.as_slice(), untold.as_slice()),
        (want_held, want_untold)
    );
}

fn step_findings(step: &str) -> Result<Vec<(String, FindingKind)>, ConfigError> {
    let file = format!(
        "f:\n  variations: {{a: 1, b: 2}}\n  targeting:\n    - {{name: held, query: 'a eq 1', variation: b}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n    - {step}\n"
    );
    let flags = Flags::from_yaml_noting(&file)?.0;
    Ok(semaffore_eval::validate_flag_file(&flags)
        .into_iter()
        .map(|finding| (finding.path, finding.kind))
        .collect())
}

fn with_query(query: &str) -> String {
    format!("{{date: 2030-01-01T00:00:00Z, targeting: [{{name: held, query: '{query}'}}]}}")
}

/// semaphore `validateScheduledSegments`: the query of every rule of every step, with or without a date.
#[rstest]
#[case::a_new_rule(r#"{date: 2030-01-01T00:00:00Z, targeting: [{name: vip, query: 'plan eqq "pro" and targetingKey in segment("beta")', variation: b}]}"#, Some("invalid query"))]
#[case::a_rule_the_step_changes(r#"{date: 2030-01-01T00:00:00Z, targeting: [{name: held, query: 'plan eqq "pro" and targetingKey in segment("beta")'}]}"#, Some("invalid query"))]
#[case::a_step_without_a_date(r#"{targeting: [{name: vip, query: 'plan eqq "pro" and targetingKey in segment("beta")', variation: b}]}"#, Some("invalid query"))]
#[case::a_disabled_rule(r#"{date: 2030-01-01T00:00:00Z, targeting: [{name: vip, disable: true, query: 'plan eqq "pro" and targetingKey in segment("beta")'}]}"#, Some("invalid query"))]
#[case::a_malformed_segment_call(
    r"{date: 2030-01-01T00:00:00Z, targeting: [{name: held, query: 'k in segment (beta)'}]}",
    Some("invalid query")
)]
#[case::a_segment_term_in_the_default_rule(r#"{date: 2030-01-01T00:00:00Z, defaultRule: {query: 'targetingKey in segment("beta")', variation: a}}"#, Some("segment terms are not allowed in the defaultRule"))]
#[case::json_logic_that_does_not_decode(
    r#"{date: 2030-01-01T00:00:00Z, targeting: [{name: held, query: '{"==": [{"var": "a"}, 1]'}]}"#,
    Some("invalid jsonlogic query")
)]
#[case::a_bad_in_segment(
    r#"{date: 2030-01-01T00:00:00Z, targeting: [{name: held, query: '{"inSegment": ["x"]}'}]}"#,
    Some("invalid")
)]
// steps that semaphore takes
#[case::a_typo_without_a_segment(with_query(r#"plan eqq "pro""#), None)]
#[case::segment_as_a_name(with_query(r#"segment eqq "pro""#), None)]
#[case::segment_call_inside_a_text(with_query(r#"name eqq "in segment(x)""#), None)]
#[case::a_word_that_ends_in_segment(with_query(r"userSegment (x)"), None)]
#[case::a_segment_term(with_query(r#"targetingKey in segment("beta")"#), None)]
#[case::in_segment_of_json_logic(with_query(r#"{"inSegment": [{"var": "a"}, "beta"]}"#), None)]
#[case::in_segment_as_a_value(with_query(r#"{"==": [{"var": "a"}, "inSegment"]}"#), None)]
#[case::a_progressive_rollout_on_a_new_variation(
    r"{date: 2030-01-01T00:00:00Z, variations: {a: 1, b: 2, c: 3}, targeting: [{name: ramp, query: 'a eq 1', progressiveRollout: {initial: {variation: a, date: 2030-01-01T00:00:00Z}, end: {variation: c, date: 2030-02-01T00:00:00Z}}}]}",
    None
)]
fn validate_flag_file(#[case] step: impl AsRef<str>, #[case] want: Option<&str>) {
    let found = step_findings(step.as_ref()).unwrap();
    assert_eq!(found.len(), usize::from(want.is_some()), "{found:?}");
    for (path, kind) in &found {
        assert_eq!(path, "scheduledRollout[0]");
        assert!(
            kind.to_string().starts_with(want.unwrap_or_default()),
            "{kind}"
        );
    }
}
