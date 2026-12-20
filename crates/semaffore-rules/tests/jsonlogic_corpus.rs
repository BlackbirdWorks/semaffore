//! Replay of a corpus recorded from the Go library.
//!
//! `jsonlogic_corpus.json` was recorded once from `jsonlogic.ApplyInterface` of `github.com/diegoholiveira/jsonlogic/v3`
//! at v3.12.1 (the library semaphore uses), by a throwaway Go program that generated the rules and contexts
//! deterministically. Each row holds a rule, a context and the outcome as semaphore sees it: the truthiness of the
//! result (`isJSONLogicTruthy`) or `"error"` where the library fails (a panic it recovers, an unknown operator). Rows
//! noted `value` wrap the rule in `===` against the exact scalar the library returned, so they pin the value, not
//! only its truthiness. The context carries `anonymous`, `key` and `targetingKey` as semaphore sets them.

use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

/// Rows the evaluator decides differently on purpose, with the reason: a bare `null` as the operand of an operator is
/// refused when the flags are loaded (the library's `IsValid`, which semaphore applies), where the corpus was recorded
/// with `ApplyInterface`, which evaluates it.
const KEPT: [(&str, &str); 1] = [(
    r#"{"!":null}"#,
    "an operand null is refused at load by IsValid",
)];

fn outcome(rule: &Value, context: &Value) -> Result<bool, String> {
    let text = rule.to_string();
    let query = Query::parse(&text).map_err(|e| e.to_string())?;
    let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
    query
        .matches(&EvalContext::new(&attributes, "user", false))
        .map_err(|e| e.to_string())
}

#[test]
fn corpus_recorded_from_the_library() {
    let rows: Vec<Value> = serde_json::from_str(include_str!("jsonlogic_corpus.json")).unwrap();
    assert!(rows.len() > 500, "corpus has {} rows", rows.len());
    let mut failures = Vec::new();
    for row in &rows {
        let rule = &row["rule"];
        let context = &row["context"];
        let got = outcome(rule, context);
        let want = row["want"]
            .as_bool()
            .map_or_else(|| Err("error".to_owned()), Ok);
        let same = match (&got, &want) {
            (Ok(a), Ok(b)) => a == b,
            (Err(_), Err(_)) => true,
            _ => false,
        };
        let line = format!("{rule} {context}");
        if !same && !KEPT.iter().any(|(kept, _)| line.contains(kept)) {
            failures.push(format!("{line}: want {want:?} got {got:?}"));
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
