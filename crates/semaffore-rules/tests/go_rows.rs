//! Rows transcribed from semaphore's rules tests (`rules/evaluate_test.go`, `rules/parser/parse_simple_test.go`):
//! the query, the context and the result. `want` is a boolean, or `"error"` when Go expects an error.

use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

#[test]
fn go_rows() {
    let rows: Vec<Value> = serde_json::from_str(include_str!("go_evaluate_rows.json")).unwrap();
    let mut failures = Vec::new();
    for row in &rows {
        let query = row["query"].as_str().unwrap();
        let attrs: Map<String, Value> = row["context"].as_object().unwrap().clone();
        let ctx = EvalContext::new(&attrs, "", false);
        let got: Result<bool, String> = Query::parse(query)
            .map_err(|e| e.to_string())
            .and_then(|q| q.matches(&ctx).map_err(|e| e.to_string()));
        let ok = match &row["want"] {
            Value::Bool(want) => got == Ok(*want),
            _ => got.is_err(),
        };
        if !ok {
            failures.push(format!(
                "{query:?} {attrs:?} want {} got {got:?}",
                row["want"]
            ));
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
