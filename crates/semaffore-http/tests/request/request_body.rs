//! The body of an evaluation request is read as semaphore's `jsonkit.Unmarshal` reads it (rows of issue 77, made by
//! `tools/golden/body`): member names that differ in case, repeated members, invalid UTF-8, lone surrogates.

use rstest::rstest;
use semaffore_http::BodyError;
use serde_json::Value;

#[rstest]
#[case::request_body_rows(include_str!("../request_body_rows.json"))]
fn decode_context(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in &rows {
        let hex = row["body"].as_str().unwrap();
        let body: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(hex.get(at..at.saturating_add(2)).unwrap(), 16).unwrap())
            .collect();
        let shown = String::from_utf8_lossy(&body);
        let got = semaffore_http::decode_context(&body)
            .map(|context| context.map_or(Value::Null, Value::Object));
        if row["error"].as_bool().unwrap() {
            if got.is_ok() {
                failures.push(format!("{shown}: Go refuses it, got {got:?}"));
            }
        } else if got.as_ref() != Ok(&row["context"]) {
            failures.push(format!("{shown}: want {}, got {got:?}", row["context"]));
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

/// README "Known differences": the limit of the JSON library on a nested context (semaphore reads 10000 levels).
#[rstest]
#[case::under_the_limit(120, true)]
#[case::over_the_limit(130, false)]
fn decode_context_nesting(#[case] depth: usize, #[case] read: bool) {
    let body = format!(
        r#"{{"context":{}1{}}}"#,
        r#"{"a":"#.repeat(depth),
        "}".repeat(depth)
    );
    assert_eq!(
        semaffore_http::decode_context(body.as_bytes()).is_ok(),
        read
    );
}

#[rstest]
#[case::no_body_list("null", Ok(&[][..]))]
#[case::no_member("{}", Ok(&[][..]))]
#[case::a_null_list(r#"{"flags":null}"#, Ok(&[][..]))]
#[case::an_empty_list(r#"{"flags":[]}"#, Ok(&[][..]))]
#[case::names_in_the_order_sent(r#"{"flags":["b","a"]}"#, Ok(&["b", "a"][..]))]
#[case::a_repeated_list_replaces(r#"{"flags":["a"],"flags":["b"]}"#, Ok(&["b"][..]))]
#[case::a_list_that_is_a_number(r#"{"flags":3}"#, Err(BodyError))]
#[case::a_name_that_is_a_number(r#"{"flags":[3]}"#, Err(BodyError))]
#[case::a_body_that_is_a_list(r#"["a"]"#, Err(BodyError))]
#[case::not_json("flags", Err(BodyError))]
#[case::an_empty_body("", Err(BodyError))]
fn decode_flag_list(#[case] body: &str, #[case] want: Result<&[&str], BodyError>) {
    let got = semaffore_http::decode_flag_list(body.as_bytes());
    let want = want.map(|names| names.iter().map(ToString::to_string).collect::<Vec<_>>());
    assert_eq!(got, want);
}
