//! The body of an evaluation request is read as semaphore's `jsonkit.Unmarshal` reads it (rows of issue 77, made by
//! `tools/golden/body`): member names that differ in case, repeated members, invalid UTF-8, lone surrogates.

use rstest::rstest;
use semaffore_http::decode_context;
use serde_json::Value;

#[rstest]
#[case::request_body_rows(include_str!("../request_body_rows.json"))]
fn bodies_are_read_as_semaphore_reads_them(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in &rows {
        let hex = row["body"].as_str().unwrap();
        let body: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(hex.get(at..at.saturating_add(2)).unwrap(), 16).unwrap())
            .collect();
        let shown = String::from_utf8_lossy(&body);
        let got = decode_context(&body).map(|context| context.map_or(Value::Null, Value::Object));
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
