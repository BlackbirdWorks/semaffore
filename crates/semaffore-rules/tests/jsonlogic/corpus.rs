//! Replay of a corpus recorded from the Go library.
//!
//! `jsonlogic_corpus.jsonl` holds rules and contexts that a throwaway Go program generated once, with the answers of
//! `jsonlogic.ApplyInterface` of the library semaphore uses. `tools/golden/jsonlogic` records the answers again; the
//! first line names the semaphore version they came from. Each row holds a rule, a context and the outcome as semaphore
//! sees it: the truthiness of the result (`isJSONLogicTruthy`) or `"error"` where the library fails (a panic it
//! recovers, an unknown operator) or `"invalid"` where `jsonlogic.IsValid` refuses the document, which the relay does
//! when the flags are loaded. Rows noted `value` wrap the rule in `===` against the exact scalar the library returned,
//! so they pin the value, not only its truthiness; a row with no note has such a rule beside it, as `pin`. The context
//! carries `anonymous`, `key` and `targetingKey` as semaphore sets them.

use rstest::rstest;
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

/// What the relay does with a row: refuse the document when the flags are loaded, fail the evaluation, or answer.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Invalid,
    Error,
    Value(bool),
}

fn outcome(rule: &Value, context: &Value) -> Outcome {
    let text = rule.to_string();
    let Ok(query) = Query::parse(&text) else {
        return Outcome::Invalid;
    };
    let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
    query
        .matches(&EvalContext::new(&attributes, "user", false))
        .map_or(Outcome::Error, Outcome::Value)
}

#[rstest]
#[case::jsonlogic_corpus(include_str!("../fixtures/jsonlogic_corpus.jsonl"))]
fn corpus_recorded_from_the_library(#[case] text: &str) {
    let mut lines = text.lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    let rows: Vec<Value> = lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(rows.len() > 500, "corpus has {} rows", rows.len());
    let mut failures = Vec::new();
    let rows = semaffore_testhelpers::sample(rows, 30);
    for row in &rows {
        let context = &row["context"];
        let mut checks = vec![(&row["rule"], &row["want"])];
        if let Some(pin) = row.get("pin") {
            checks.push((pin, &row["pinned"]));
        }
        for (rule, want) in checks {
            let got = outcome(rule, context);
            let want = match want {
                Value::Bool(answer) => Outcome::Value(*answer),
                Value::String(text) if text == "invalid" => Outcome::Invalid,
                _ => Outcome::Error,
            };
            if got != want {
                failures.push(format!("{rule} {context}: want {want:?} got {got:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} rows differ:\n{}",
        failures.len(),
        rows.len(),
        failures.join("\n")
    );
}
