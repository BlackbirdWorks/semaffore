//! Comparisons of a context number with a number literal, as semaphore answers them (`rules/parser/int_operation.go`
//! and `float_operation.go`): an integer literal is compared with a float by exact value.
//!
//! `go_number_rows.json` holds one row per line, recorded at semaphore `2ec9cb502` by `tools/golden/numbers/main.go`.
//! NaN and the infinities have no row: a JSON value does not hold them. The recorder converts each context as a request
//! is converted (`ConvertEvaluationCtxFromRequest`), so the test does too; a value that was not converted is below.

use rstest::rstest;
use semaffore_rules::num::{float_to_int, is_integral};
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

fn as_a_request(value: &mut Value) {
    let float = value.as_f64().filter(|_| value.is_f64());
    if let Some(whole) = float.filter(|f| is_integral(*f)).and_then(float_to_int) {
        *value = Value::from(whole);
    }
}

/// An attribute that no request conversion touched, as one of `evaluation.contextEnrichment`.
#[rstest]
#[case::a_whole_float_equals_an_integer("x eq 5", "5.0", true)]
#[case::a_whole_float_is_in_no_list_of_integers("x in [5,7]", "5.0", false)]
#[case::an_integer_above_the_signed_range_is_not_greater("x gt 100", "18446744073709551615", false)]
#[case::nor_unequal("x ne 100", "18446744073709551615", false)]
#[case::nor_compared_with_a_float("x gt 1.5", "18446744073709551615", false)]
fn an_unconverted_number_compares_as_in_semaphore(
    #[case] query: &str,
    #[case] number: &str,
    #[case] want: bool,
) {
    let value = serde_json::from_str(number).unwrap();
    let attributes = Map::from_iter([("x".to_owned(), value)]);
    let query = Query::parse(query).unwrap();
    let got = query.matches(&EvalContext::new(&attributes, "user", false));
    assert_eq!(got.ok(), Some(want));
}

#[rstest]
#[case::go_number_rows(include_str!("../fixtures/go_number_rows.json"))]
fn numbers_compare_as_in_semaphore(#[case] text: &str) {
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let rows = semaffore_testhelpers::sample(rows, 30);
    let mut failures = Vec::new();
    for row in &rows {
        let text = row["query"].as_str().unwrap();
        let mut attributes: Map<String, Value> = row["context"].as_object().unwrap().clone();
        attributes.values_mut().for_each(as_a_request);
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
