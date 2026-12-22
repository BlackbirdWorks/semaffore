//! Property tests of the bootstrap YAML reader (`FuzzParseConfig` in semaphore reads the flag file; the bootstrap file
//! has the same exposure: text from outside): no panic, no hang, and a document that was read is read the same twice.
//! A crash found by a run becomes a row of `REGRESSIONS`.

use std::time::Duration;

use proptest::prelude::*;
use semaffore_config::Bootstrap;
use semaffore_testhelpers::gofuzz;
use serde_json::Value;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

/// Read `text`; true when it was accepted. A document read twice gives the same answer.
fn read(text: String) -> bool {
    gofuzz::bounded(LIMIT, STACK, move || {
        let first = Bootstrap::from_yaml(&text);
        let second = Bootstrap::from_yaml(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        if let (Err(a), Err(b)) = (&first, &second) {
            assert_eq!(a.to_string(), b.to_string());
        }
        first.is_ok()
    })
}

/// The documents of the golden rows and the complete fixtures: valid or nearly valid bootstrap files.
fn seeds() -> Vec<String> {
    let mut out = vec![include_str!("fixtures/bootstrap-s3-valkey.yaml").to_owned()];
    // Miri reads about a kilobyte of YAML in a minute: the fixture of 4 KB is left to normal CI
    if !cfg!(miri) {
        out.push(include_str!("fixtures/bootstrap-full-refused.yaml").to_owned());
    }
    // Under Miri, cutting the lines of this file of megabytes alone takes minutes, and `bootstrap_golden` samples it
    let rows = if cfg!(miri) {
        ""
    } else {
        include_str!("golden/bootstrap_rows.jsonl")
    };
    for line in rows.lines() {
        let Ok(row) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(doc) = row.get("doc").and_then(Value::as_str) {
            out.push(doc.to_owned());
        }
    }
    out
}

fn damaged() -> impl Strategy<Value = String> {
    let pieces = vec![
        "",
        ":",
        "- ",
        "{",
        "}",
        "[",
        "]",
        "&a ",
        "*a",
        "<<: ",
        "!!str ",
        "\t",
        "\"",
        "'",
        "|\n",
        "\n  ",
        "version: 2\n",
        "null",
        "~",
        "1e999",
        "0x1F",
        "%",
        "\u{feff}",
        "\\u0000",
        "---\n",
        "...\n",
    ];
    (
        prop::sample::select(seeds()),
        prop::collection::vec(
            (any::<usize>(), 0usize..12, prop::sample::select(pieces)),
            1..4,
        ),
    )
        .prop_map(|(mut text, edits)| {
            for (at, len, piece) in edits {
                text = gofuzz::damage(&text, at, len, piece);
            }
            text
        })
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(300))]

    #[test]
    fn any_text_never_panics(text in if cfg!(miri) { "\\PC{0,40}" } else { "\\PC{0,300}" }) {
        read(text);
    }

    #[test]
    fn any_bytes_that_are_text_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..if cfg!(miri) { 40 } else { 300 })) {
        if let Ok(text) = String::from_utf8(bytes) {
            read(text);
        }
    }

    #[test]
    fn a_nearly_valid_document_never_panics(text in damaged()) {
        read(text);
    }

    #[test]
    // depths up to 1500: the scanner of the YAML parser is quadratic in unclosed flow nesting (40000 openers take 8 s to
    // 19 s in a debug build); the bound of the test is the one that keeps the run short, the finding is in the pull request
    fn a_nesting_of_any_depth_is_bounded(depth in 0usize..if cfg!(miri) { 64 } else { 1500 }, open in prop::sample::select(vec!["[", "{a: ", "- ", "? "])) {
        read(format!("version: 2\nserver: {}", open.repeat(depth)));
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let go = include_str!("fuzz_seeds/FuzzParseConfig-159b86cba7016a58");
    texts.extend(
        gofuzz::bytes(go)
            .into_iter()
            .filter_map(|b| String::from_utf8(b).ok()),
    );
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(
        accepted >= if cfg!(miri) { 1 } else { 2 },
        "the complete fixtures are valid: {accepted} accepted"
    );
}
