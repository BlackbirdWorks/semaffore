//! Property tests of the segments document reader (`FuzzSegmentsDocument` in semaphore): no panic, no hang, a document
//! read twice reads the same. A crash found by a run becomes a row of `REGRESSIONS`.

use std::time::Duration;

use proptest::prelude::{Just, Strategy, any, prop, prop_oneof, proptest};
use rstest::rstest;
use semaffore_testhelpers::gofuzz;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

fn read(text: String) -> bool {
    gofuzz::bounded(LIMIT, STACK, move || {
        let first = semaffore_testhelpers::segments_document(&text);
        let second = semaffore_testhelpers::segments_document(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        first.is_ok()
    })
    .unwrap()
}

fn seeds() -> Vec<String> {
    let mut out = vec![
        include_str!("../fixtures/segments-dynamic.yaml").to_owned(),
        include_str!("../fixtures/segments-mixed.yaml").to_owned(),
        include_str!("../fixtures/segments-static.yaml").to_owned(),
        include_str!("../fixtures/segments-valkey-lookup.yaml").to_owned(),
        include_str!("../fixtures/invalid-segments-keys-snapshot.yaml").to_owned(),
    ];
    let go = include_str!("../fixtures/fuzz_seeds/FuzzSegmentsDocument-empty-static-members");
    out.extend(
        gofuzz::bytes(go)
            .into_iter()
            .filter_map(|b| String::from_utf8(b).ok()),
    );
    out
}

/// A document built from members: names, member lists and the kind keys in any mixture.
fn generated() -> impl Strategy<Value = String> {
    let member = prop_oneof![
        "[a-z0-9-]{0,8}",
        Just("\"\"".to_owned()),
        Just("~".to_owned()),
        "\\PC{0,6}"
    ];
    let segment = (
        prop::option::of("[a-z]{0,6}"),
        prop::collection::vec(member, 0..5),
        prop::sample::select(vec![
            "members", "keys", "snapshot", "lookup", "rule", "query",
        ]),
    )
        .prop_map(|(name, members, field)| {
            let name = name.map_or(String::new(), |n| format!("name: {n}, "));
            format!("{{{name}{field}: [{}]}}", members.join(", "))
        });
    prop::collection::vec(segment, 0..5).prop_map(|segments| {
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{}",
            segments
                .iter()
                .map(|s| format!(
                    "  - {s}
"
                ))
                .collect::<Vec<_>>()
                .concat()
        )
    })
}

fn damaged() -> impl Strategy<Value = String> {
    let pieces = vec![
        "", ":", "- ", "{", "}", "[", "]", "&a ", "*a", "<<: ", "\t", "\"", "'", "\n  ", "null",
        "~", "---\n",
    ];
    (
        prop_oneof![prop::sample::select(seeds()), generated()],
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
    fn a_generated_document_never_panics(text in generated()) {
        read(text);
    }

    #[test]
    fn a_nearly_valid_document_never_panics(text in damaged()) {
        read(text);
    }
}

#[rstest]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(accepted >= 1, "some fixtures are valid");
}
