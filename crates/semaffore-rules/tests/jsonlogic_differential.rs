//! The cases of the fuzz target `jsonlogic_differential` against the answers of the library semaphore uses, and the
//! known differences.
//!
//! `jsonlogic_fuzz_rows.jsonl` holds the library's answer for every checked-in input of
//! `fuzz/corpus/jsonlogic_differential`. `tools/golden/differential.sh` records it, and compares more inputs, through
//! the variables read here:
//!
//! - `SEMAFFORE_FUZZ_CORPUS`: directories of inputs, separated by `:`; the checked-in one when left out.
//! - `SEMAFFORE_FUZZ_INPUTS`: a file to write their cases to, sorted, for the recording. Nothing is compared then.
//! - `SEMAFFORE_FUZZ_ROWS`: a recorded file to compare with in place of the checked-in one.

use std::collections::{BTreeMap, HashMap};

use rstest::rstest;
use semaffore_testhelpers::rulecase::differential::{
    DATA_LIST_IN_WRITTEN_LIST, KNOWN, Known, OPERATION_IN_WRITTEN_LIST, answer, case, difference,
    key, known,
};
use serde_json::{Value, json};

#[test]
#[cfg_attr(miri, ignore = "reads files, which Miri isolation refuses")]
fn fuzz_inputs_answer_as_the_library() {
    let checked_in = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fuzz/corpus/jsonlogic_differential"
    );
    let directories = std::env::var("SEMAFFORE_FUZZ_CORPUS");
    // each case once, in the order of its key
    let cases: BTreeMap<String, (Value, Value)> = directories
        .as_deref()
        .unwrap_or(checked_in)
        .split(':')
        .flat_map(|directory| std::fs::read_dir(directory).unwrap())
        .filter_map(|entry| case(&std::fs::read(entry.unwrap().path()).unwrap()))
        .map(|(rule, context)| (key(&rule, &context), (rule, context)))
        .collect();
    assert!(!cases.is_empty());

    if let Ok(path) = std::env::var("SEMAFFORE_FUZZ_INPUTS") {
        let inputs: Vec<String> = cases
            .values()
            .map(|(rule, context)| json!({ "rule": rule, "context": context }).to_string())
            .collect();
        std::fs::write(path, inputs.join("\n")).unwrap();
        return;
    }

    let text = std::env::var("SEMAFFORE_FUZZ_ROWS").map_or_else(
        |_| include_str!("jsonlogic_fuzz_rows.jsonl").to_owned(),
        |path| std::fs::read_to_string(path).unwrap(),
    );
    let mut lines = text.lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    let rows: HashMap<String, Value> = lines
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            (key(&row["rule"], &row["context"]), row)
        })
        .collect();

    let mut failures = Vec::new();
    for (name, (rule, context)) in &cases {
        match rows.get(name) {
            None => failures.push(format!(
                "{name}: no recorded answer, run tools/golden/differential.sh --record"
            )),
            Some(row) if known(rule, context).is_none() => failures.extend(difference(row)),
            Some(_) => {}
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// One row for each known difference: what the library answers and what the engine answers today. A fix makes the row
/// fail; then take the difference off the list. `jsonlogic_known_rows.jsonl` holds the library's answers, recorded by
/// `tools/golden/jsonlogic` and compared again by `tools/golden/drift.sh`.
/// The library's answers for the known differences, one row for each, in the order of `KNOWN`.
fn recorded_known() -> serde_json::Result<Vec<Value>> {
    include_str!("jsonlogic_known_rows.jsonl")
        .lines()
        .skip(1)
        .map(serde_json::from_str)
        .collect()
}

#[test]
fn every_known_difference_is_recorded_and_has_a_case() {
    assert_eq!(
        KNOWN,
        [OPERATION_IN_WRITTEN_LIST, DATA_LIST_IN_WRITTEN_LIST]
    );
    assert_eq!(recorded_known().unwrap().len(), KNOWN.len());
}

/// One case for each known difference: what the library answers and what the engine answers today. A fix makes the case
/// fail; then take the difference off the list. `jsonlogic_known_rows.jsonl` holds the library's answers, recorded by
/// `tools/golden/jsonlogic` and compared again by `tools/golden/drift.sh`.
#[rstest]
#[case::operation_in_written_list(
    0,
    OPERATION_IN_WRITTEN_LIST,
    r#"{"all":[[1],{"some":[[{"!":[{"var":"a"}]}],{"==":[{"var":"!.0"},true]}]}]}"#,
    json!(false)
)]
#[case::data_list_in_written_list(
    1,
    DATA_LIST_IN_WRITTEN_LIST,
    r#"{"all":[[1],{"some":[[{"var":"l"}],{"in":[{"var":""},"[object Object]"]}]}]}"#,
    json!(true)
)]
fn known_differences_are_as_listed(
    #[case] at: usize,
    #[case] listed: Known,
    #[case] rule: &str,
    #[case] engine: Value,
) {
    let context = json!({ "a": true, "l": [1, 2] });
    let library = &recorded_known().unwrap()[at];
    let rule: Value = serde_json::from_str(rule).unwrap();
    assert_eq!(KNOWN.get(at), Some(&listed));
    assert_eq!(library["rule"], rule, "record the rows again");
    assert_eq!(library["context"], context);
    assert_eq!(known(&rule, &context), Some(listed), "{rule}");
    assert_eq!(answer(&rule, &context), engine, "{rule}");
    assert_ne!(library["want"], engine, "{rule}");
}

/// A `var` on its own in a written list is compared where the value it names cannot be a list.
#[rstest]
#[case::a_text("[1]", "a", None)]
#[case::the_data_of_a_number_list("[1]", "", None)]
#[case::a_name_not_there("[1]", "nobody", None)]
#[case::a_name_not_there_over_a_data_list(r#"{"var":"items"}"#, "nobody", None)]
#[case::a_list("[1]", "l", Some(DATA_LIST_IN_WRITTEN_LIST))]
#[case::an_object("[1]", "o", Some(DATA_LIST_IN_WRITTEN_LIST))]
#[case::the_data_of_a_nested_list("[[1]]", "", Some(DATA_LIST_IN_WRITTEN_LIST))]
fn known_compares_a_var_that_cannot_be_a_list(
    #[case] subject: &str,
    #[case] name: &str,
    #[case] want: Option<Known>,
) {
    let context = json!({ "a": "x", "l": [1, 2], "o": { "k": 1 }, "items": [1] });
    let rule: Value = serde_json::from_str(&format!(
        r#"{{"all":[{subject},{{"some":[[{{"var":"{name}"}}],{{"==":[1,1]}}]}}]}}"#
    ))
    .unwrap();
    assert_eq!(known(&rule, &context), want, "{rule}");
    if want.is_none() {
        assert!(answer(&rule, &context).is_boolean(), "{rule}");
    }
}
