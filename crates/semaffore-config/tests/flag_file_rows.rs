//! Whole flag files read as the Go relay reads them. Each row of `flag_file_rows.jsonl` is the text of a flag file
//! and what the Go relay did with it (a relay run over the file as the only file of a keyed set): `"refuse"` when the
//! set was not served, else the value of every flag it served. The rows are generated from Go and need no Go at test
//! time. `flag_file_gaps.jsonl` lists every row on which this reader differs, with the reason; a row that stops
//! differing fails the test. The two files with sizes that do not belong in the repository are built here.

use std::collections::BTreeMap;

use semaffore_config::Flags;
use serde_json::Value as Json;

const ROWS: &str = include_str!("fixtures/flag_file_rows.jsonl");
const GAPS: &str = include_str!("fixtures/flag_file_gaps.jsonl");

/// What this reader serves for a file: the value of the default variation of each flag, or `None` when it refuses.
fn read(text: &str) -> Option<BTreeMap<String, Json>> {
    let flags = Flags::from_yaml(text).ok()?;
    let mut served = BTreeMap::new();
    for (key, flag) in flags.0 {
        let name = flag.default_rule?.variation?;
        let value = flag.variations?.get(&name)?.clone();
        // a null variation is refused when the file is checked, as the variation rows say
        if value.is_null() {
            return None;
        }
        served.insert(key, serde_json::to_value(value).ok()?);
    }
    Some(served)
}

fn same(left: &Json, right: &Json) -> bool {
    match (left, right) {
        (Json::Number(a), Json::Number(b)) => a.as_f64() == b.as_f64(),
        (Json::Array(a), Json::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
        }
        (Json::Object(a), Json::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, x)| b.get(k).is_some_and(|y| same(x, y)))
        }
        _ => left == right,
    }
}

fn differs(want: &Json, got: Option<&BTreeMap<String, Json>>) -> bool {
    match (want, got) {
        (Json::String(s), None) if s == "refuse" => false,
        (Json::Object(o), Some(got)) => o["flags"].as_object().is_none_or(|flags| {
            flags.len() != got.len()
                || flags
                    .iter()
                    .any(|(k, w)| got.get(k).is_none_or(|g| !same(w, g)))
        }),
        _ => true,
    }
}

#[test]
fn flag_file_rows_agree_with_the_go_relay() {
    let gaps: BTreeMap<String, String> = GAPS
        .lines()
        .filter_map(|line| serde_json::from_str::<Json>(line).ok())
        .map(|row| {
            (
                row["yaml"].as_str().unwrap_or_default().to_owned(),
                row["reason"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    let mut unexpected = Vec::new();
    let mut fixed = Vec::new();
    let mut count = 0usize;
    for line in ROWS.lines() {
        let row: Json = serde_json::from_str(line).expect("row");
        count += 1;
        let input = row["yaml"].as_str().unwrap_or_default().to_owned();
        let got = read(&input);
        let differs = differs(&row["want"], got.as_ref());
        match (differs, gaps.contains_key(&input)) {
            (true, false) => unexpected.push(format!(
                "[{}] {input:?} go {} rust {got:?}",
                row["class"], row["want"]
            )),
            (false, true) => fixed.push(input),
            _ => {}
        }
    }
    assert!(count > 100, "rows: {count}");
    assert!(
        fixed.is_empty(),
        "rows listed as gaps that agree now: {fixed:?}"
    );
    assert!(
        unexpected.is_empty(),
        "{} rows differ:\n{}",
        unexpected.len(),
        unexpected.join("\n")
    );
}

/// The two rows of the Go run that are too large for a fixture: a hundred thousand anchors and a 600 000 byte scalar are
/// served by the Go relay, and so by this reader, which holds each file once.
#[test]
fn large_flag_files_are_served_as_the_go_relay_serves_them() {
    let anchors = (0..100_000)
        .map(|n| format!("&a{n} 1"))
        .collect::<Vec<_>>()
        .join(", ");
    let long = "x".repeat(600_000);
    let head = "variations: {a: 1}, defaultRule: {variation: a}";
    for (name, text, key) in [
        (
            "anchors",
            format!("d: {{{head}, zz: [{anchors}]}}\nf: {{{head}}}\n"),
            "f",
        ),
        (
            "long scalar",
            format!("f: {{variations: {{a: '{long}'}}, defaultRule: {{variation: a}}}}\n"),
            "f",
        ),
    ] {
        let served = read(&text).unwrap_or_default();
        assert!(served.contains_key(key), "{name}: served {}", served.len());
    }
}
