//! What stands behind the first document of a file, for every YAML reader. Each row of `after_document_rows.jsonl` is a
//! file and whether the Go reader of that kind takes it: `flagsource.DecodeSetFile`, `flagspec.ParseFlagsTree` with
//! `UnmarshalFlags`, `flagspec.UnmarshalSegments` and `bootstrap.Parse`.

#![cfg(test)]

use semaffore_config::{Bootstrap, Flags, SegmentsDocument, SetFile};
use serde::Deserialize;

const ROWS: &str = include_str!("golden/after_document_rows.jsonl");

#[derive(Deserialize)]
struct Row {
    reader: String,
    name: String,
    text: String,
    accept: bool,
}

#[test]
fn what_stands_behind_the_first_document_is_taken_as_in_semaphore() {
    let mut read = 0;
    let mut differing = Vec::new();
    let lines = semaffore_testhelpers::sample(ROWS.lines().collect(), 20);
    for line in &lines {
        let row: Result<Row, _> = serde_json::from_str(line);
        assert!(row.is_ok(), "a row does not read");
        let Ok(row) = row else { continue };
        let accept = match row.reader.as_str() {
            "set" => SetFile::from_yaml(&row.text).is_ok(),
            "flag" => Flags::from_yaml(&row.text).is_ok(),
            "seg" => SegmentsDocument::from_yaml(&row.text).is_ok(),
            "boot" => Bootstrap::from_yaml(&row.text).is_ok(),
            other => panic!("unknown reader {other}"),
        };
        read += 1;
        if accept != row.accept {
            differing.push((row.reader, row.name, row.accept));
        }
    }
    assert_eq!(read, lines.len());
    assert!(cfg!(miri) || read > 150, "{read} rows");
    assert_eq!(differing, Vec::<(String, String, bool)>::new());
}

/// The lookahead counts from the byte the document ends at, which a byte order mark and characters of more than one
/// byte must not move. Go takes the first of each pair and refuses the second.
#[test]
fn the_reading_ahead_counts_from_the_end_of_the_document() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: bool,
    }
    const FIRST: &str = "name: \u{e9}\u{e9}\u{e9}\u{e9}\nflags:\n- {key: f.yaml}\n";
    let cases = [
        Case {
            name: "wide characters, far fault",
            input: "...\n] ] @\n",
            want: true,
        },
        Case {
            name: "wide characters, near fault",
            input: "...\n] @\n",
            want: false,
        },
        Case {
            name: "wide characters behind the document",
            input: "...\n'\u{e9}' '\u{e9}' @\n",
            want: true,
        },
    ];
    for case in cases {
        for start in ["", "\u{feff}"] {
            let got = SetFile::from_yaml(&format!("{start}{FIRST}{}", case.input)).is_ok();
            assert_eq!(got, case.want, "{} {start:?}", case.name);
        }
    }
}
