//! Generated JSON Logic expressions against the answers of the library semaphore uses.
//!
//! The rules and contexts come from the grammar of the fuzz target `jsonlogic_differential`
//! (`semaffore_testhelpers::rulecase::differential`), fed by `proptest` bytes with a fixed seed.
//! `jsonlogic_generated_rows.jsonl` holds, for the same cases in the same order, what
//! `jsonlogic.ApplyInterface` answered (`tools/golden/jsonlogic/main.go`, which also says how to record them again
//! after a change of the generator); its first line names the semaphore version they came from. `want` is the truthiness of the result,
//! `"error"` or `"invalid"`; `pin` is the rule wrapped in `===` against the value the library returned,
//! so the value is compared too and not only its truthiness. A case of a known difference (`KNOWN`) is not compared.

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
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

#[test]
#[cfg_attr(miri, ignore = "writes a file, which Miri isolation refuses")]
fn generated_expressions_answer_as_the_library() {
    let cases = cases();
    let inputs: Vec<String> = cases
        .iter()
        .map(|(rule, context)| json!({ "rule": rule, "context": context }).to_string())
        .collect();
    let written = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("jsonlogic_inputs.jsonl");
    std::fs::write(&written, inputs.join("\n")).unwrap();

    let mut lines = include_str!("jsonlogic_generated_rows.jsonl").lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    let rows: Vec<Value> = lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let stale = "the generator and the recorded rows differ: record them again";
    assert_eq!(
        rows.len(),
        cases.len(),
        "{stale}, from {}",
        written.display()
    );

    let mut failures = Vec::new();
    for (row, (rule, context)) in
        semaffore_testhelpers::sample(rows.into_iter().zip(cases).collect(), 30)
    {
        assert!(
            row["rule"] == rule && row["context"] == context,
            "{stale}, from {}",
            written.display()
        );
        if known(&rule, &context).is_none() {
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
