//! Property tests of the flag file reader (`semaffore_testhelpers::flags`, the entry point of a flag file; `FuzzParseConfig` in
//! semaphore): arbitrary bytes and generated YAML with anchors, aliases and merges: no panic, no hang. A crash found by
//! a run becomes a row of `REGRESSIONS`.

use std::time::Duration;

use proptest::prelude::*;
use semaffore_config::ConfigError;
use semaffore_testhelpers::gofuzz;
use serde_json::Value;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// The longest run of openers tried: the input cap of the fuzz targets' engine (fuzz/targets.yaml).
const NESTING_BYTES: usize = 64 * 1024;
const OPENERS: [&str; 4] = ["[", "{a: ", "- ", "? "];

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

fn read(text: String) -> bool {
    gofuzz::bounded(LIMIT, STACK, move || {
        let first = semaffore_testhelpers::flags(&text);
        let second = semaffore_testhelpers::flags(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        first.is_ok()
    })
}

fn seeds() -> Vec<String> {
    let mut out: Vec<String> = [
        include_str!("fixtures/flags-basic.yaml"),
        include_str!("fixtures/flags-goff.yaml"),
        include_str!("fixtures/flags-numbers.yaml"),
        include_str!("fixtures/flags-quoted-strings.yaml"),
        include_str!("fixtures/flags-rollouts.yaml"),
    ]
    .map(str::to_owned)
    .into();
    for (file, key) in [
        (include_str!("fixtures/flag_file_rows.jsonl"), "yaml"),
        (include_str!("fixtures/flag_file_faults.jsonl"), "input"),
    ] {
        // under Miri the two row tests sample these files; here they only seed the fuzzing
        for line in file.lines().take(if cfg!(miri) { 3 } else { usize::MAX }) {
            let Ok(row) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if let Some(text) = row.get(key).and_then(Value::as_str) {
                out.push(text.to_owned());
            }
        }
    }
    let go = include_str!("fuzz_seeds/FuzzParseConfig-159b86cba7016a58");
    out.extend(
        gofuzz::bytes(go)
            .into_iter()
            .filter_map(|b| String::from_utf8(b).ok()),
    );
    out
}

/// Flag files made of anchors, aliases and merges over small flags.
fn generated() -> impl Strategy<Value = String> {
    let value = prop_oneof![
        Just("1".to_owned()),
        Just("true".to_owned()),
        Just("\"x\"".to_owned()),
        Just("{a: 1}".to_owned()),
        Just("[1, 2]".to_owned()),
        Just("*a".to_owned()),
        Just("*b".to_owned()),
        Just("<<".to_owned()),
    ];
    let entry = (
        prop::sample::select(vec!["", "&a ", "&b ", "<<: *a\n    ", "<<: [*a, *b]\n    "]),
        prop::collection::vec(("[a-z]{1,4}", value), 0..4),
    )
        .prop_map(|(anchor, members)| {
            let body: Vec<String> = members.iter().map(|(k, v)| format!("{k}: {v}")).collect();
            format!("{anchor}{{{}}}", body.join(", "))
        });
    prop::collection::vec(("[a-z]{1,4}", entry), 0..5).prop_map(|flags| {
        flags
            .iter()
            .map(|(name, entry)| {
                format!("{name}:\n  variations: {entry}\n  defaultRule: {{variation: a}}\n")
            })
            .collect::<Vec<_>>()
            .concat()
    })
}

/// A billion-laughs shape inside the variations of one flag: each level has the previous one `fan` times.
fn explosive(levels: usize, fan: usize) -> String {
    let mut lines = vec!["f:\n  variations:\n    a0: &a0 [x, x]\n".to_owned()];
    for level in 1..levels {
        let before = level.saturating_sub(1);
        let aliases = vec![format!("*a{before}"); fan].join(", ");
        lines.push(format!("    a{level}: &a{level} [{aliases}]\n"));
    }
    lines.push("  defaultRule: {variation: a0}\n".to_owned());
    lines.concat()
}

/// Small expansions are read, large ones are refused: both reach the aliases.
#[test]
fn an_alias_explosion_is_expanded_up_to_a_bound() {
    struct Case {
        levels: usize,
        fan: usize,
        accepted: bool,
    }
    let cases = [
        Case {
            levels: 2,
            fan: 2,
            accepted: true,
        },
        Case {
            levels: 4,
            fan: 5,
            accepted: true,
        },
        Case {
            levels: 10,
            fan: 5,
            accepted: false,
        },
        Case {
            levels: 11,
            fan: 5,
            accepted: false,
        },
    ];
    for Case {
        levels,
        fan,
        accepted,
    } in semaffore_testhelpers::sample(Vec::from(cases), 2)
    {
        let text = explosive(levels, fan);
        assert_eq!(read(text.clone()), accepted, "{levels} levels of {fan}");
        if !accepted {
            let refusal = semaffore_testhelpers::flags(&text);
            assert!(
                matches!(&refusal, Err(ConfigError::Invalid { reason, .. }) if reason == "the document is too deep or too large"),
                "{levels} levels of {fan}: {refusal:?}"
            );
        }
    }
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
        "!!binary ",
        "\t",
        "\"",
        "'",
        "\n  ",
        "null",
        "~",
        "---\n",
        "...\n",
        "? ",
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
    fn any_bytes_that_are_text_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..if cfg!(miri) { 40 } else { 300 })) {
        if let Ok(text) = String::from_utf8(bytes) {
            read(text);
        }
    }

    #[test]
    fn generated_anchors_aliases_and_merges_never_panic(text in generated()) {
        read(text);
    }

    #[test]
    fn an_alias_explosion_is_bounded(levels in 1usize..if cfg!(miri) { 8 } else { 12 }, fan in 2usize..6) {
        read(explosive(levels, fan));
    }

    #[test]
    fn a_nearly_valid_file_never_panics(text in damaged()) {
        read(text);
    }

    #[test]
    fn a_nesting_of_any_depth_is_bounded(len in 0usize..if cfg!(miri) { 256 } else { NESTING_BYTES }, open in prop::sample::select(OPENERS.to_vec())) {
        read(format!("f: {}", nested(open, len)));
    }
}

fn nested(open: &str, len: usize) -> String {
    open.chars().cycle().take(len).collect()
}

#[test]
#[cfg_attr(miri, ignore = "too large for Miri")]
fn a_nesting_of_the_longest_length_is_bounded() {
    for open in OPENERS {
        read(format!("f: {}", nested(open, NESTING_BYTES)));
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(
        accepted >= 5,
        "the fixtures are valid flag files: {accepted}"
    );
}
