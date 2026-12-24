//! Replay of a corpus recorded from the Go library.
//!
//! `jsonlogic_corpus.json` was recorded once from `jsonlogic.ApplyInterface` of `github.com/diegoholiveira/jsonlogic/v3`
//! at v3.12.1, answers recorded again at v3.12.2 (the library semaphore uses), by a throwaway Go program that generated the rules and contexts
//! deterministically. Each row holds a rule, a context and the outcome as semaphore sees it: the truthiness of the
//! result (`isJSONLogicTruthy`) or `"error"` where the library fails (a panic it recovers, an unknown operator) or `"invalid"` where `jsonlogic.IsValid` refuses the document, which
//! the relay does when the flags are loaded (the throwaway program checked `IsValid` first, as the relay does). Rows
//! noted `value` wrap the rule in `===` against the exact scalar the library returned, so they pin the value, not
//! only its truthiness. The context carries `anonymous`, `key` and `targetingKey` as semaphore sets them.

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

#[test]
fn corpus_recorded_from_the_library() {
    let rows: Vec<Value> = serde_json::from_str(include_str!("jsonlogic_corpus.json")).unwrap();
    assert!(rows.len() > 500, "corpus has {} rows", rows.len());
    let mut failures = Vec::new();
    let rows = semaffore_testhelpers::sample(rows, 30);
    for row in &rows {
        let rule = &row["rule"];
        let context = &row["context"];
        let got = outcome(rule, context);
        let want = match &row["want"] {
            Value::Bool(answer) => Outcome::Value(*answer),
            Value::String(text) if text == "invalid" => Outcome::Invalid,
            _ => Outcome::Error,
        };
        if got != want {
            failures.push(format!("{rule} {context}: want {want:?} got {got:?}"));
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
