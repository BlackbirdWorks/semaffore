//! Comparisons of a context number with a number literal, as semaphore answers them (`rules/parser/int_operation.go`
//! and `float_operation.go`): an integer literal is compared with a float by exact value.
//!
//! `go_number_rows.json` holds one row per line, recorded at semaphore `2ec9cb502` by `tools/golden/numbers/main.go`.
//! NaN and the infinities have no row: a JSON value does not hold them.

use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

#[test]
fn numbers_compare_as_in_semaphore() {
    let rows: Vec<Value> = include_str!("go_number_rows.json")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let rows = semaffore_testhelpers::sample(rows, 30);
    let mut failures = Vec::new();
    for row in &rows {
        let text = row["query"].as_str().unwrap();
        let attributes: Map<String, Value> = row["context"].as_object().unwrap().clone();
        let query = Query::parse(text);
        let got = query.ok().map_or_else(
            || Value::from("invalid"),
            |query| {
                query
                    .matches(&EvalContext::new(&attributes, "user", false))
                    .map_or_else(|_| Value::from("error"), Value::from)
            },
        );
        if got != row["want"] {
            failures.push(format!(
                "{text} {}: want {} got {got}",
                row["context"], row["want"]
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
