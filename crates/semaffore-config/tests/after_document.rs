//! What stands behind the first document of a file, for every YAML reader. Each row of `after_document_rows.jsonl` is a
//! file and whether the Go reader of that kind takes it: `flagsource.DecodeSetFile`, `flagspec.ParseFlagsTree` with
//! `UnmarshalFlags`, `flagspec.UnmarshalSegments` and `bootstrap.Parse`.

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::set_file_from_yaml;
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    reader: String,
    name: String,
    text: String,
    accept: bool,
}

#[rstest]
#[case::after_document_rows(include_str!("golden/after_document_rows.jsonl"))]
fn what_stands_behind_the_first_document_is_taken_as_in_semaphore(#[case] rows_text: &str) {
    let mut read = 0_usize;
    let mut differing = Vec::new();
    let lines = semaffore_testhelpers::sample(rows_text.lines().collect(), 20);
    for line in &lines {
        let row: Result<Row, _> = serde_json::from_str(line);
        assert!(row.is_ok(), "a row does not read");
        let Ok(row) = row else { continue };
        let accept = match row.reader.as_str() {
            "set" => set_file_from_yaml(&row.text).is_ok(),
            "flag" => semaffore_testhelpers::flags(&row.text).is_ok(),
            "seg" => semaffore_testhelpers::segments_document(&row.text).is_ok(),
            "boot" => semaffore_testhelpers::bootstrap(&row.text).is_ok(),
            other => panic!("unknown reader {other}"),
        };
        read = read.saturating_add(1);
        if accept != row.accept {
            differing.push((row.reader, row.name, row.accept));
        }
    }
    assert_eq!(read, lines.len());
    assert!(cfg!(miri) || read > 150, "{read} rows");
    assert_eq!(differing, Vec::<(String, String, bool)>::new());
}

const FIRST: &str = "name: \u{e9}\u{e9}\u{e9}\u{e9}\nflags:\n- {key: f.yaml}\n";

/// The lookahead counts from the byte the document ends at, which a byte order mark and characters of more than one
/// byte must not move. Go takes the first of each pair and refuses the second.
#[rstest]
#[case::wide_characters_far_fault("...\n] ] @\n", true)]
#[case::wide_characters_near_fault("...\n] @\n", false)]
#[case::wide_characters_behind_the_document("...\n'\u{e9}' '\u{e9}' @\n", true)]
fn the_reading_ahead_counts_from_the_end_of_the_document(
    #[case] input: &str,
    #[case] want: bool,
    #[values("", "\u{feff}")] start: &str,
) {
    let got = set_file_from_yaml(&format!("{start}{FIRST}{input}")).is_ok();
    assert_eq!(got, want);
}
