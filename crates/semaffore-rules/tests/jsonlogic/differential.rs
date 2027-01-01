//! The cases of the fuzz target `jsonlogic_differential` against the answers of the library semaphore uses, and the
//! known differences.
//!
//! `jsonlogic_fuzz_rows.jsonl` holds the library's answer for every checked-in input of
//! `fuzz/corpus/jsonlogic_differential`, and no other: a case without its row fails, and without
//! `SEMAFFORE_FUZZ_CORPUS` so does a row without its input. `tools/golden/differential.yaml` records it, and compares
//! more inputs, through the variables read here. Without them the test reads only what was embedded at compile time.
//!
//! - `SEMAFFORE_FUZZ_CORPUS`: directories of inputs, separated by `:`; the checked-in one when left out.
//! - `SEMAFFORE_FUZZ_INPUTS`: a file to write their cases to, sorted, for the recording. Nothing is compared then.
//! - `SEMAFFORE_FUZZ_ROWS`: a recorded file to compare with in place of the checked-in one.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use include_dir::{Dir, include_dir};
use rstest::rstest;
use semaffore_testhelpers::rulecase::differential::{
    DATA_LIST_IN_WRITTEN_LIST, KNOWN, Known, OPERATION_IN_WRITTEN_LIST, answer, case, difference,
    key, known,
};
use serde_json::{Value, json};

static CHECKED_IN: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../../fuzz/corpus/jsonlogic_differential");

/// The inputs: the files of the directories of `SEMAFFORE_FUZZ_CORPUS`, or the embedded checked-in ones. A recording
/// (`SEMAFFORE_FUZZ_INPUTS`) without that variable reads the checked-in directory itself, which may have gained inputs
/// since the build.
fn inputs() -> Vec<Cow<'static, [u8]>> {
    let directories = std::env::var("SEMAFFORE_FUZZ_CORPUS").ok().or_else(|| {
        std::env::var_os("SEMAFFORE_FUZZ_INPUTS").map(|_| {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../fuzz/corpus/jsonlogic_differential"
            )
            .to_owned()
        })
    });
    directories.map_or_else(
        || {
            CHECKED_IN
                .files()
                .map(|file| Cow::Borrowed(file.contents()))
                .collect()
        },
        |directories| {
            directories
                .split(':')
                .flat_map(|directory| std::fs::read_dir(directory).unwrap())
                .map(|entry| Cow::Owned(std::fs::read(entry.unwrap().path()).unwrap()))
                .collect()
        },
    )
}

#[rstest]
#[cfg_attr(miri, ignore = "reads files, which Miri isolation refuses")]
fn fuzz_inputs_answer_as_the_library() {
    // each case once, in the order of its key
    let cases: BTreeMap<String, (Value, Value)> = inputs()
        .iter()
        .filter_map(|input| case(input))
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
        |_| include_str!("../fixtures/jsonlogic_fuzz_rows.jsonl").to_owned(),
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
                "{name}: no recorded answer, run toolkit golden refresh --config tools/golden/differential.yaml --only record"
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

    // other directories may hold only a part of the recorded cases
    if std::env::var_os("SEMAFFORE_FUZZ_CORPUS").is_none() {
        let unused: Vec<&String> = rows
            .keys()
            .filter(|name| !cases.contains_key(*name))
            .collect();
        assert!(
            unused.is_empty(),
            "recorded answers without an input: {unused:?}"
        );
    }
}

/// One row for each known difference: what the library answers and what the engine answers today. A fix makes the row
/// fail; then take the difference off the list. `jsonlogic_known_rows.jsonl` holds the library's answers, recorded by
/// `tools/golden/jsonlogic` and compared again by `tools/golden/golden.yaml`.
#[rstest]
fn known_differences_are_as_listed() {
    struct Row {
        known: Known,
        rule: &'static str,
        engine: Value,
    }
    let rows = [
        Row {
            known: OPERATION_IN_WRITTEN_LIST,
            rule: r#"{"all":[[1],{"some":[[{"!":[{"var":"a"}]}],{"==":[{"var":"!.0"},true]}]}]}"#,
            engine: json!(false),
        },
        Row {
            known: DATA_LIST_IN_WRITTEN_LIST,
            rule: r#"{"all":[[1],{"some":[[{"var":"l"}],{"in":[{"var":""},"[object Object]"]}]}]}"#,
            engine: json!(true),
        },
    ];
    let context = json!({ "a": true, "l": [1, 2] });
    let recorded: Vec<Value> = include_str!("../fixtures/jsonlogic_known_rows.jsonl")
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();

    assert_eq!(rows.iter().map(|row| row.known).collect::<Vec<_>>(), KNOWN);
    assert_eq!(recorded.len(), rows.len());
    for (row, library) in rows.into_iter().zip(&recorded) {
        let rule: Value = serde_json::from_str(row.rule).unwrap();
        assert_eq!(library["rule"], rule, "record the rows again");
        assert_eq!(library["context"], context);
        assert_eq!(known(&rule, &context), Some(row.known), "{rule}");
        assert_eq!(answer(&rule, &context), row.engine, "{rule}");
        assert_ne!(library["want"], row.engine, "{rule}");
    }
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
