//! Rows transcribed from semaphore's rules tests (`rules/evaluate_test.go`, `rules/parser/parse_simple_test.go`):
//! the query, the context and the result. `want` is a boolean, or `"error"` when Go expects an error.

use rstest::rstest;
use semaffore_rules::{EvalContext, EvalError, ParseError, Query};
use serde_json::{Map, Value};

#[derive(Debug)]
enum RowError {
    Parse(ParseError),
    Eval(EvalError),
}

#[rstest]
#[case::go_evaluate_rows(include_str!("../fixtures/go_evaluate_rows.json"))]
fn go_rows(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in &rows {
        let query = row["query"].as_str().unwrap();
        let attrs: Map<String, Value> = row["context"].as_object().unwrap().clone();
        let ctx = EvalContext::new(&attrs, "", false);
        let got: Result<bool, RowError> = Query::parse(query)
            .map_err(RowError::Parse)
            .and_then(|q| q.matches(&ctx).map_err(RowError::Eval));
        let ok = match &row["want"] {
            Value::Bool(want) => matches!(got, Ok(have) if have == *want),
            Value::String(want) if want == "error" => {
                matches!(got, Err(RowError::Parse(_) | RowError::Eval(_)))
            }
            _ => false,
        };
        if !ok {
            let rendered = match &got {
                Ok(val) => format!("Ok({val})"),
                Err(RowError::Parse(err)) => format!("Err(Parse({err}))"),
                Err(RowError::Eval(err)) => format!("Err(Eval({err}))"),
            };
            failures.push(format!(
                "{query:?} {attrs:?} want {} got {rendered}",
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
