//! A flag written as JSON is byte for byte the text of semaphore. `golden/flag_json.jsonl` is recorded from semaphore
//! (commit 2ec9cb5020fecb51b1e3546ccf307bb02b3a58c9) with `tools/golden/flag_json` over `golden/flag_json.yaml`.

use std::collections::BTreeMap;

use semaffore_config::{Flags, gojson};
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    key: String,
    json: String,
}

#[test]
fn every_field_of_a_flag_is_written_as_semaphore_writes_it() {
    let (flags, _) = Flags::from_yaml_noting(include_str!("golden/flag_json.yaml")).unwrap();
    let want: BTreeMap<String, String> = include_str!("golden/flag_json.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Row>(line).unwrap())
        .map(|row| (row.key, row.json))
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
    assert_eq!(got, want);
}

#[test]
fn a_written_flag_reads_back_and_writes_the_same_text() {
    let (flags, _) = Flags::from_yaml_noting(include_str!("golden/flag_json.yaml")).unwrap();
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
