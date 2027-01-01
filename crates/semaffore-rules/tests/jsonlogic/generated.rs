//! Generated JSON Logic expressions against the answers of the library semaphore uses.
//!
//! The rules and contexts come from the grammar of the fuzz target `jsonlogic_differential`
//! (`semaffore_testhelpers::rulecase::differential`), fed by `proptest` bytes with a fixed seed.
//! `jsonlogic_generated_rows.jsonl` holds the recorded cases and what
//! `jsonlogic.ApplyInterface` answered (`tools/golden/jsonlogic/main.go`, which also says how to record them again
//! after a change of the generator); its first line names the semaphore version they came from. `want` is the truthiness of the result,
//! `"error"` or `"invalid"`; `pin` is the rule wrapped in `===` against the value the library returned,
//! so the value is compared too and not only its truthiness. A case of a known difference (`KNOWN`) is not compared.

use proptest::prelude::{Strategy, any, prop};
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use rstest::rstest;
use semaffore_testhelpers::rulecase::differential::{case, difference, known};
use serde_json::{Value, json};

const SEED: [u8; 32] = *b"semaffore jsonlogic generator 01";
const CASES: usize = 1500;
/// Bytes a case is drawn from.
const BYTES: usize = 512;

/// The same cases on every run and every machine.
fn cases() -> Vec<(Value, Value)> {
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &SEED);
    let mut runner = TestRunner::new_with_rng(Config::default(), rng);
    let strategy = prop::collection::vec(any::<u8>(), BYTES);
    (0..CASES)
        .filter_map(|_| strategy.new_tree(&mut runner).ok())
        .filter_map(|tree| case(&tree.current()))
        .collect()
}

#[rstest]
#[case::jsonlogic_generated_rows(include_str!("../fixtures/jsonlogic_generated_rows.jsonl"))]
#[cfg_attr(miri, ignore = "writes a file, which Miri isolation refuses")]
fn generated_expressions_answer_as_the_library(#[case] text: &str) {
    let generated = cases();
    let inputs: Vec<String> = generated
        .iter()
        .map(|(rule, context)| json!({ "rule": rule, "context": context }).to_string())
        .collect();
    let written = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("jsonlogic_inputs.jsonl");
    std::fs::write(&written, inputs.join("\n")).unwrap();

    let mut lines = text.lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    let rows: Vec<Value> = lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let stale: Vec<usize> = (0..generated.len().max(rows.len()))
        .filter(|&at| {
            let now = generated.get(at).map(|(rule, context)| (rule, context));
            now != rows.get(at).map(|row| (&row["rule"], &row["context"]))
        })
        .collect();
    assert!(
        stale.is_empty(),
        "the generator no longer gives {} of the recorded cases (first at {:?}): record them again from {}",
        stale.len(),
        stale.first(),
        written.display()
    );

    let mut failures = Vec::new();
    for row in semaffore_testhelpers::sample(rows, 30) {
        if known(&row["rule"], &row["context"]).is_none() {
            failures.extend(difference(&row));
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
