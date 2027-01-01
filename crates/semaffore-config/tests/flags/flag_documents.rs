//! Ordinary flag files (anchors, aliases, merge keys, block text, comments, line endings, a byte order mark) read as
//! semaphore reads them. Each row of `fixtures/golden/flag_documents.jsonl` is a file and the JSON semaphore writes for
//! each of its flags, recorded with `tools/golden/flag_json` in its `documents` mode.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::{Flags, gojson};
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    name: String,
    yaml: String,
    #[serde(default)]
    refused: bool,
    #[serde(default)]
    flags: BTreeMap<String, String>,
}

/// The JSON of each flag of a file; `None` for a file that is refused.
fn written(text: &str) -> Option<BTreeMap<String, String>> {
    let (flags, _) = Flags::from_yaml_noting(text).ok()?;
    flags
        .0
        .iter()
        .map(|(key, flag)| {
            let text = String::from_utf8(gojson::to_vec(flag).ok()?).ok()?;
            Some((key.clone(), text))
        })
        .collect()
}

#[rstest]
#[case::flag_documents(include_str!("../fixtures/golden/flag_documents.jsonl"))]
fn a_flag_file_is_read_as_semaphore_reads_it(#[case] rows_text: &str) {
    let mut differing = Vec::new();
    let mut count = 0_usize;
    for line in rows_text.lines() {
        let row: Row = serde_json::from_str(line).expect("a row of the fixture");
        count = count.saturating_add(1);
        // Miri reads YAML thousands of times slower: a spread sample of the rows
        if cfg!(miri) && count % 8 != 1 {
            continue;
        }
        let want = (!row.refused).then_some(row.flags);
        let got = written(&row.yaml);
        if got != want {
            differing.push(format!("{}\n  go   {want:?}\n  here {got:?}", row.name));
        }
    }
    assert!(count > 30, "rows: {count}");
    assert!(differing.is_empty(), "{}", differing.join("\n"));
}
