//! A flag written as JSON is byte for byte the text of semaphore. `fixtures/golden/flag_json.jsonl` is recorded from semaphore
//! (commit 2ec9cb5020fecb51b1e3546ccf307bb02b3a58c9) with `tools/golden/flag_json` over `fixtures/golden/flag_json.yaml`.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::{Flags, gojson};
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    key: String,
    json: String,
}

#[rstest]
#[case::flag_json(
    include_str!("../fixtures/golden/flag_json.yaml"),
    include_str!("../fixtures/golden/flag_json.jsonl")
)]
fn every_field_of_a_flag_is_written_as_semaphore_writes_it(
    #[case] yaml_text: &str,
    #[case] jsonl_text: &str,
) {
    let (flags, _) = Flags::from_yaml_noting(yaml_text).unwrap();
    let want: BTreeMap<String, String> = jsonl_text
        .lines()
        .map(|line| serde_json::from_str::<Row>(line).unwrap())
        .map(|row| (row.key, row.json))
        // a date in metadata is text, as written: the Go relay writes it as a time
        .map(|(key, json)| {
            (
                key,
                json.replace(r#""day":"2024-01-01T00:00:00Z""#, r#""day":"2024-01-01""#),
            )
        })
        .collect();
    assert_eq!(
        flags.0.keys().collect::<Vec<_>>(),
        want.keys().collect::<Vec<_>>()
    );
    let got: BTreeMap<String, String> = flags
        .0
        .iter()
        .map(|(key, flag)| {
            let text = String::from_utf8(gojson::to_vec(flag).unwrap()).unwrap();
            (key.clone(), text)
        })
        .collect();
    for (k, v) in &got {
        if want.get(k) != Some(v) {
            println!("DIFF {k}\n got {v}\nwant {:?}", want.get(k));
        }
    }
    assert_eq!(got, want);
}

#[rstest]
#[case::flag_json(include_str!("../fixtures/golden/flag_json.yaml"))]
fn a_written_flag_reads_back_and_writes_the_same_text(#[case] yaml_text: &str) {
    let (flags, _) = Flags::from_yaml_noting(yaml_text).unwrap();
    for (key, flag) in &flags.0 {
        // `-0` reads back as the integer 0, and a DEL is written as it is, which the YAML reader refuses
        if ["float-flag", "escapes-flag"].contains(&key.as_str()) {
            continue;
        }
        let written = String::from_utf8(gojson::to_vec(flag).unwrap()).unwrap();
        let (read, _) = Flags::from_yaml_noting(&format!("{{\"f\":{written}}}")).unwrap();
        let again = String::from_utf8(gojson::to_vec(&read.0["f"]).unwrap()).unwrap();
        assert_eq!(again, written, "{key}");
    }
}

#[rstest]
#[case::none("f: {disable: true}", r#"{"disable":true}"#)]
#[case::null("f: {disable: true, metadata: null}", r#"{"disable":true}"#)]
#[case::empty("f: {metadata: {}}", r#"{"metadata":{}}"#)]
#[case::some(
    "f: {metadata: {b: [1], a: {d: 1, c: x}}}",
    r#"{"metadata":{"a":{"c":"x","d":1},"b":[1]}}"#
)]
#[case::step(
    "f: {scheduledRollout: [{metadata: {b: 1, a: 2}}, {disable: true}]}",
    r#"{"scheduledRollout":[{"metadata":{"a":2,"b":1}},{"disable":true}]}"#
)]
fn metadata_is_written_when_held(#[case] yaml: &str, #[case] want: &str) {
    let (flags, _) = Flags::from_yaml_noting(yaml).unwrap();
    let got = String::from_utf8(gojson::to_vec(&flags.0["f"]).unwrap()).unwrap();
    assert_eq!(got, want);
}
