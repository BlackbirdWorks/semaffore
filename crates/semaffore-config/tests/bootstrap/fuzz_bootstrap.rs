//! Property tests of the bootstrap YAML reader (`FuzzParseConfig` in semaphore reads the flag file; the bootstrap file
//! has the same exposure: text from outside): no panic, no hang, and a document that was read is read the same twice.
//! A crash found by a run becomes a `#[case]` of the marker table and a row of `REGRESSIONS`.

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

/// the reader refuses it and names the key; the fuzz target took that name for a secret it had written
const THE_MARKER_WORD_IS_A_KEY_OF_THE_FILE: (&str, &str) = (
    "the_marker_word_is_a_key_of_the_file",
    include_str!("../../../../fuzz/corpus/bootstrap_yaml/the_marker_word_is_a_key_of_the_file"),
);

/// the fuzz target wrote its marker as a key of the `client` block, where a key is a setting and is told
const A_KEY_WRITTEN_INTO_THE_CLIENT_BLOCK: (&str, &str) = (
    "a_key_written_into_the_client_block",
    include_str!("../../../../fuzz/corpus/bootstrap_yaml/a_key_written_into_the_client_block"),
);

/// the owner's name `client` is no `client` block: the target wrote its marker into the entry's `tls`
const A_VALKEY_CONNECTION_NAMED_CLIENT_WITH_TLS: (&str, &str) = (
    "a_valkey_connection_named_client_with_tls",
    include_str!(
        "../../../../fuzz/corpus/bootstrap_yaml/a_valkey_connection_named_client_with_tls"
    ),
);

/// the same, into the `credentials` of the entry
const AN_S3_CONNECTION_NAMED_CLIENT_WITH_CREDENTIALS: (&str, &str) = (
    "an_s3_connection_named_client_with_credentials",
    include_str!(
        "../../../../fuzz/corpus/bootstrap_yaml/an_s3_connection_named_client_with_credentials"
    ),
);

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[
    THE_MARKER_WORD_IS_A_KEY_OF_THE_FILE,
    A_KEY_WRITTEN_INTO_THE_CLIENT_BLOCK,
    A_VALKEY_CONNECTION_NAMED_CLIENT_WITH_TLS,
    AN_S3_CONNECTION_NAMED_CLIENT_WITH_CREDENTIALS,
];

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
        semaffore_testhelpers::decoded_corpus(include_str!("../golden/bootstrap_rows.jsonl.b64"))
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

/// What the `bootstrap_yaml` target checks of a marker written into each regression.
#[rstest]
#[case::the_marker_word_is_a_key_of_the_file(THE_MARKER_WORD_IS_A_KEY_OF_THE_FILE)]
#[case::a_key_written_into_the_client_block(A_KEY_WRITTEN_INTO_THE_CLIENT_BLOCK)]
#[case::a_valkey_connection_named_client_with_tls(A_VALKEY_CONNECTION_NAMED_CLIENT_WITH_TLS)]
#[case::an_s3_connection_named_client_with_credentials(
    AN_S3_CONNECTION_NAMED_CLIENT_WITH_CREDENTIALS
)]
fn a_regression_tells_no_marker_the_fuzz_target_writes(#[case] regression: (&str, &str)) {
    let (name, text) = regression;
    secrets::check_markers(name, text);
}

#[rstest]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let go = include_str!("../fuzz_seeds/FuzzParseConfig-159b86cba7016a58");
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
