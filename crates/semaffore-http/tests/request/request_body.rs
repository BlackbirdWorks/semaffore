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

fn enrich_anon(value: bool) -> Arc<Map<String, Value>> {
    let mut map = Map::new();
    map.insert("anonymous".to_owned(), Value::Bool(value));
    Arc::new(map)
}

#[rstest]
#[case::key_only_rich_context(
    br#"{"context":{"targetingKey":"u1","plan":"pro","nested":{"a":[1,2.0,true,null,"x"]}}}"#,
    &[][..],
    None,
    false,
)]
#[case::selective_subset(
    br#"{"context":{"targetingKey":"u1","plan":"pro","age":31,"unused":{"k":"v"}}}"#,
    &["plan", "age"][..],
    None,
    false,
)]
#[case::dup_conflict_in_skipped(
    br#"{"context":{"targetingKey":"u1","unused":"a","unused":1}}"#,
    &[][..],
    None,
    true,
)]
#[case::dup_same_type_in_skipped(
    br#"{"context":{"targetingKey":"u1","unused":"a","unused":"b"}}"#,
    &[][..],
    None,
    true,
)]
#[case::nested_dup_conflict_in_skipped(
    br#"{"context":{"targetingKey":"u1","unused":{"x":1,"x":"s"}}}"#,
    &[][..],
    None,
    true,
)]
#[case::escaped_dup_key(
    br#"{"context":{"targetingKey":"u1","a":1,"\u0061":"s"}}"#,
    &[][..],
    None,
    true,
)]
#[case::repeated_context_fallback(
    br#"{"context":{"targetingKey":"u1","plan":"free"},"context":{"plan":"pro"}}"#,
    &["plan"][..],
    None,
    true,
)]
#[case::anonymous_enrichment_overrides(
    br#"{"context":{"targetingKey":"u1","anonymous":true,"plan":"pro"}}"#,
    &["plan"][..],
    Some(false),
    false,
)]
#[case::bucketing_key_anonymous(
    br#"{"context":{"targetingKey":"u1","anonymous":true,"unused":1}}"#,
    &["anonymous"][..],
    None,
    false,
)]
#[case::wide_object_fallback(
    br#"{"context":{"a0":0,"a1":1,"a2":2,"a3":3,"a4":4,"a5":5,"a6":6,"a7":7,"a8":8,"a9":9,"b0":0,"b1":1,"b2":2,"b3":3,"b4":4,"b5":5,"b6":6,"plan":"pro","targetingKey":"u1"}}"#,
    &["plan"][..],
    None,
    true,
)]
#[case::null_body(b"null", &["plan"][..], None, false)]
#[case::empty_object(b"{}", &["plan"][..], None, false)]
#[case::null_context(br#"{"context":null}"#, &["plan"][..], None, false)]
#[case::number_out_of_range(br#"{"context":{"targetingKey":"u1","huge":1e999}}"#, &[][..], None, false)]
#[case::non_string_targeting_key(br#"{"context":{"targetingKey":123,"plan":"pro"}}"#, &["plan"][..], None, false)]
#[case::reserved_semaphore_date_stripped_when_disallowed(
    br#"{"context":{"targetingKey":"u1","semaphore":{"currentDateTime":"2026-01-01T00:00:00Z","flagList":["a"]}}}"#,
    &["semaphore"][..],
    None,
    false,
)]
#[case::reserved_gofeatureflag_date_stripped_when_disallowed(
    br#"{"context":{"targetingKey":"u1","gofeatureflag":{"currentDateTime":"2026-01-01T00:00:00Z","extra":1}}}"#,
    &["gofeatureflag"][..],
    None,
    false,
)]
fn decode_eval_context_for_matches_full(
    #[case] body: &[u8],
    #[case] needed: &[&str],
    #[case] enrichment_anon: Option<bool>,
    #[case] falls_back: bool,
) {
    for allow_date in [false, true] {
        let enrichment = enrichment_anon.map_or_else(Arc::default, enrich_anon);
        let wanted: Vec<Box<str>> = needed.iter().map(|name| Box::from(*name)).collect();
        let full = decode_eval_context(body, allow_date, false, &enrichment)
            .map(|opt| opt.map(|(c, _)| c));
        let fast = semaffore_http::decode_eval_context_for(body, allow_date, &enrichment, &wanted);
        match (full, fast) {
            (Err(e1), Err(e2)) => assert_eq!(e1, e2),
            (Ok(None), Ok(None)) => {}
            (Ok(Some(expected)), Ok(Some(actual))) => {
                assert_eq!(actual.key, expected.key);
                assert_eq!(actual.anonymous, expected.anonymous);
                for name in needed {
                    assert_eq!(
                        actual.attributes.get(*name),
                        expected.attributes.get(*name),
                        "allow_date={allow_date}, attr={name}"
                    );
                }
                if falls_back {
                    assert_eq!(actual.attributes, expected.attributes);
                } else {
                    assert!(
                        actual
                            .attributes
                            .keys()
                            .all(|key| needed.contains(&key.as_str()))
                    );
                }
            }
            (full, fast) => {
                panic!("mismatch (allow_date={allow_date}): full={full:?}, fast={fast:?}")
            }
        }
    }
}

struct StubClock;

impl semaffore_eval::Clock for StubClock {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

struct BetaSegments;

impl semaffore_rules::SegmentLookup for BetaSegments {
    fn answer(&self, segment: &str, subject: Option<&Value>) -> semaffore_rules::SegmentAnswer {
        let member = segment == "beta" && subject.and_then(Value::as_str) == Some("u42");
        semaffore_rules::SegmentAnswer {
            state: if member {
                semaffore_rules::SegmentState::Member
            } else {
                semaffore_rules::SegmentState::NotMember
            },
            status: semaffore_rules::SegmentStatus::Healthy,
        }
    }
}

#[rstest]
#[case::native_query(
    r#"f: {variations: {off: false, on: true}, targeting: [{query: 'plan eq "pro"', variation: on}], defaultRule: {variation: off}}"#,
    br#"{"context":{"targetingKey":"u1","plan":"pro","unused":{"x":1}}}"#,
    true,
)]
#[case::json_logic(
    r#"f: {variations: {off: false, on: true}, targeting: [{query: '{"==":[{"var":"tier"},"gold"]}', variation: on}], defaultRule: {variation: off}}"#,
    br#"{"context":{"targetingKey":"u1","tier":"gold","unused":9}}"#,
    true,
)]
#[case::nested_json_logic(
    r#"f: {variations: {off: false, on: true}, targeting: [{query: '{"and":[{"==":[{"var":"a.b"},1]},{"in":["x",{"var":"tags"}]}]}', variation: on}], defaultRule: {variation: off}}"#,
    br#"{"context":{"targetingKey":"u1","a":{"b":1},"tags":["x","y"],"extra":"ignored"}}"#,
    true,
)]
#[case::segment_term_path(
    r#"f: {variations: {off: false, on: true}, targeting: [{query: 'user.id in segment("beta")', variation: on}], defaultRule: {variation: off}}"#,
    br#"{"context":{"targetingKey":"other","user":{"id":"u42"},"ignored":true}}"#,
    true,
)]
#[case::dotted_bucketing_key(
    r#"f: {variations: {a: "a", b: "b"}, bucketingKey: "org.id", defaultRule: {percentage: {a: 50, b: 50}}}"#,
    br#"{"context":{"targetingKey":"u1","org":{"id":"acme-42"},"ignored":[1,2,3]}}"#,
    true,
)]
#[case::date_reading_flag_falls_back(
    r"f: {variations: {off: false, on: true}, defaultRule: {variation: off}, scheduledRollout: [{date: 2030-01-01T00:00:00Z, defaultRule: {variation: on}}]}",
    br#"{"context":{"targetingKey":"u1","semaphore":{"currentDateTime":"2031-01-01T00:00:00Z"}}}"#,
    false,
)]
fn decode_eval_context_for_evaluation_parity(
    #[case] yaml: &str,
    #[case] body: &[u8],
    #[case] expect_selective: bool,
) {
    let flag_def = semaffore_config::Flags::from_yaml_noting(yaml)
        .unwrap()
        .0
        .0
        .remove("f")
        .unwrap();
    let queries = semaffore_eval::Queries::for_flags([&flag_def]);
    let flag = semaffore_eval::PreparedFlag::new_at(flag_def, &queries, 0).with_flag_key("f");
    let needed = flag.needed_attributes();
    assert_eq!(needed.is_some(), expect_selective);
    let enrichment = Arc::default();
    let full = decode_eval_context(body, true, false, &enrichment)
        .unwrap()
        .unwrap()
        .0;
    let inputs = semaffore_eval::EvalInputs::new(&StubClock, &BetaSegments);
    let expected = semaffore_eval::evaluate(&flag, "f", &full, inputs);
    if let Some(needed) = needed {
        let fast = semaffore_http::decode_eval_context_for(body, true, &enrichment, needed)
            .unwrap()
            .unwrap();
        let actual = semaffore_eval::evaluate(&flag, "f", &fast, inputs);
        assert_eq!(actual.variation, expected.variation);
        assert_eq!(actual.reason, expected.reason);
        assert_eq!(actual.value, expected.value);
    }
}
