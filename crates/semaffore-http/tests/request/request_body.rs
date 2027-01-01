//! The body of an evaluation request is read as semaphore's `jsonkit.Unmarshal` reads it (rows of issue 77, made by
//! `tools/golden/body`): member names that differ in case, repeated members, invalid UTF-8, lone surrogates.

use std::sync::Arc;

use rstest::rstest;
use semaffore_http::{BodyError, decode_eval_context};
use serde_json::{Map, Value};

/// The context the evaluation routes read from `body`, as one object: the key is its `targetingKey` again.
fn decode_context(body: &[u8]) -> Result<Option<Map<String, Value>>, BodyError> {
    let read = decode_eval_context(body, true, false, &Arc::default())?;
    Ok(read.map(|(context, _)| {
        let mut members = context.attributes;
        if !context.key.is_empty() {
            members.insert("targetingKey".to_owned(), Value::String(context.key));
        }
        members
    }))
}

#[rstest]
#[case::request_body_rows(include_str!("../fixtures/request_body_rows.json"))]
fn decode_eval_context_as_go_records(#[case] text: &str) {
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

/// README "Known differences": the limit of the JSON library on a nested context (semaphore reads 10000 levels).
#[rstest]
#[case::under_the_limit(120, true)]
#[case::over_the_limit(130, false)]
fn decode_eval_context_nesting(#[case] depth: usize, #[case] read: bool) {
    let body = format!(
        r#"{{"context":{}1{}}}"#,
        r#"{"a":"#.repeat(depth),
        "}".repeat(depth)
    );
    assert_eq!(decode_context(body.as_bytes()).is_ok(), read);
}

fn deep() -> Vec<u8> {
    format!("{{\"flags\":{}{}}}", "[".repeat(1500), "]".repeat(1500)).into_bytes()
}

/// The rows of `flag_configuration_request` in `internal/jsoncompat/testdata/fixtures/input.txt`, and a few more.
#[rstest]
#[case::valid(br#"{"flags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::first_upper(br#"{"Flags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::all_upper(br#"{"FLAGS":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::snake_case(br#"{"fl_ags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::duplicate_member(br#"{"flags":["a","b"],"flags":["c"]}"#, Some(&["c"][..]))]
#[case::duplicate_wrong_case(br#"{"flags":["a","b"],"FLAGS":["c"]}"#, Some(&["c"][..]))]
#[case::unknown_member(br#"{"flags":["a"],"x":{"y":[1]}}"#, Some(&["a"][..]))]
#[case::null_document(b"null", Some(&[][..]))]
#[case::empty_object(b"{}", Some(&[][..]))]
#[case::null_list(br#"{"flags":null}"#, Some(&[][..]))]
#[case::empty_list(br#"{"flags":[]}"#, Some(&[][..]))]
#[case::lone_surrogate_elsewhere(br#"{"flags":["a"],"s":"\ud800A"}"#, Some(&["a"][..]))]
#[case::invalid_utf8(b"{\"flags\":[\"a\xff\"]}", Some(&["a\u{fffd}"][..]))]
#[case::array_document(b"[]", None)]
#[case::number_document(b"1", None)]
#[case::empty_input(b"", None)]
#[case::trailing_value(b"{} {}", None)]
#[case::trailing_garbage(b"{}x", None)]
#[case::trailing_comma(br#"{"flags":["a"],}"#, None)]
#[case::text_for_a_list(br#"{"flags":"a"}"#, None)]
#[case::number_for_a_list(br#"{"flags":3}"#, None)]
#[case::object_for_a_list(br#"{"flags":{}}"#, None)]
#[case::number_in_the_list(br#"{"flags":[1]}"#, None)]
#[case::byte_order_mark(b"\xef\xbb\xbf{}", None)]
#[case::deep_nesting(&deep(), None)]
fn decode_flag_list(
    #[case] body: &[u8],
    // the list the body holds; none for one that is refused
    #[case] want: Option<&[&str]>,
) {
    let want = want.map(|list| list.iter().map(ToString::to_string).collect::<Vec<_>>());
    assert_eq!(semaffore_http::decode_flag_list(body).ok(), want);
}
