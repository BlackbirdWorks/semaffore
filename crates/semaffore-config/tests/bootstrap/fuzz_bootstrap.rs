//! Property tests of the bootstrap YAML reader (`FuzzParseConfig` in semaphore reads the flag file; the bootstrap file
//! has the same exposure: text from outside): no panic, no hang, and a document that was read is read the same twice.
//! A crash found by a run becomes a `#[case]` of the regression table.

use crate::secrets;

use rstest::rstest;
use std::time::Duration;

use proptest::prelude::{Strategy, any, prop, proptest};
use semaffore_testhelpers::gofuzz;
use serde_json::Value;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// The longest run of openers tried: the input cap of the fuzz targets' engine (fuzz/targets.yaml).
const NESTING_BYTES: usize = 64 * 1024;
const OPENERS: [&str; 4] = ["[", "{a: ", "- ", "? "];

/// Read `text`; true when it was accepted. A document read twice gives the same answer.
fn read(text: String) -> bool {
    gofuzz::bounded(LIMIT, STACK, move || {
        let first = semaffore_testhelpers::bootstrap(&text);
        let second = semaffore_testhelpers::bootstrap(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        if let (Err(a), Err(b)) = (&first, &second) {
            assert_eq!(a.to_string(), b.to_string());
        }
        first.is_ok()
    })
    .unwrap()
}

/// The documents of the golden rows and the complete fixtures: valid or nearly valid bootstrap files.
fn seeds() -> Vec<String> {
    let mut out = vec![semaffore_testhelpers::fill(include_str!(
        "../fixtures/bootstrap-s3-valkey.yaml"
    ))];
    // Miri reads about a kilobyte of YAML in a minute: the fixture of 4 KB is left to normal CI
    if !cfg!(miri) {
        out.push(semaffore_testhelpers::fill(include_str!(
            "../fixtures/bootstrap-full-ignored.yaml"
        )));
    }
    // Under Miri, cutting the lines of this file of megabytes alone takes minutes, and `bootstrap_golden` samples it
    let rows = if cfg!(miri) {
        Some(String::new())
    } else {
        semaffore_testhelpers::decoded_corpus(include_str!(
            "../fixtures/golden/bootstrap_rows.jsonl.b64"
        ))
    };
    assert!(rows.is_some(), "the encoded corpus does not decode");
    for line in rows.iter().flat_map(|rows| rows.lines()) {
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
    fn a_nesting_of_any_depth_is_bounded(len in 0usize..if cfg!(miri) { 256 } else { NESTING_BYTES }, open in prop::sample::select(OPENERS.to_vec())) {
        read(format!("version: 2\nserver: {}", nested(open, len)));
    }
}

fn nested(open: &str, len: usize) -> String {
    open.chars().cycle().take(len).collect()
}

#[rstest]
#[case::lists("[")]
#[case::mappings("{a: ")]
#[case::block_lists("- ")]
#[case::explicit_keys("? ")]
#[cfg_attr(miri, ignore = "too large for Miri")]
fn a_nesting_of_the_longest_length_is_bounded(#[case] open: &str) {
    read(format!(
        "version: 2\nserver: {}",
        nested(open, NESTING_BYTES)
    ));
}

/// The documents that crashed or hung a run, or failed a check of the `bootstrap_yaml` target: each is read, and
/// passes the marker check of the target.
#[rstest]
// the reader refuses it and names the key; the fuzz target took that name for a secret it had written
#[case::the_marker_word_is_a_key_of_the_file((
    "the_marker_word_is_a_key_of_the_file",
    include_str!("../../../../fuzz/corpus/bootstrap_yaml/the_marker_word_is_a_key_of_the_file"),
))]
// the fuzz target wrote its marker as a key of the `client` block, where a key is a setting and is told
#[case::a_key_written_into_the_client_block((
    "a_key_written_into_the_client_block",
    include_str!("../../../../fuzz/corpus/bootstrap_yaml/a_key_written_into_the_client_block"),
))]
// the owner's name `client` is no `client` block: the target wrote its marker into the entry's `tls`
#[case::a_valkey_connection_named_client_with_tls((
    "a_valkey_connection_named_client_with_tls",
    include_str!(
        "../../../../fuzz/corpus/bootstrap_yaml/a_valkey_connection_named_client_with_tls"
    ),
))]
// the same, into the `credentials` of the entry
#[case::an_s3_connection_named_client_with_credentials((
    "an_s3_connection_named_client_with_credentials",
    include_str!(
        "../../../../fuzz/corpus/bootstrap_yaml/an_s3_connection_named_client_with_credentials"
    ),
))]
fn a_regression_is_read_and_tells_no_marker(#[case] regression: (&str, &str)) {
    let (name, text) = regression;
    read(text.to_owned());
    secrets::check_markers(name, text);
}

#[rstest]
fn the_seeds_never_panic() {
    let mut texts = seeds();
    let go = include_str!("../fixtures/fuzz_seeds/FuzzParseConfig-159b86cba7016a58");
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
