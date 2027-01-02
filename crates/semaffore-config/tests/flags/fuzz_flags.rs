//! Property tests of the flag file reader (`semaffore_testhelpers::flags`, the entry point of a flag file; `FuzzParseConfig` in
//! semaphore): arbitrary bytes and generated YAML with anchors, aliases and merges: no panic, no hang. A crash found by
//! a run becomes a row of `REGRESSIONS`.

use rstest::rstest;
use std::time::Duration;

use proptest::prelude::{Just, Strategy, any, prop, prop_oneof, proptest};
use semaffore_config::ConfigError;
use semaffore_testhelpers::gofuzz;
use serde_json::Value;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// The longest run of openers tried: the input cap of the fuzz targets' engine (fuzz/targets.yaml).
const NESTING_BYTES: usize = 64 * 1024;
const OPENERS: [&str; 4] = ["[", "{a: ", "- ", "? "];

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[(
    "merges of merges under a key nobody reads, past the replay limit",
    include_str!("../../../../fuzz/corpus/flag_file/alias_merge_bomb"),
)];

fn read(text: String) -> bool {
    gofuzz::bounded(LIMIT, STACK, move || {
        let first = semaffore_testhelpers::flags(&text);
        let second = semaffore_testhelpers::flags(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        first.is_ok()
    })
    .unwrap()
}

fn seeds() -> Vec<String> {
    let mut out: Vec<String> = [
        include_str!("../fixtures/flags-basic.yaml"),
        include_str!("../fixtures/flags-goff.yaml"),
        include_str!("../fixtures/flags-numbers.yaml"),
        include_str!("../fixtures/flags-quoted-strings.yaml"),
        include_str!("../fixtures/flags-rollouts.yaml"),
    ]
    .map(str::to_owned)
    .into();
    for (file, key) in [
        (include_str!("../fixtures/flag_file_rows.jsonl"), "yaml"),
        (include_str!("../fixtures/flag_file_faults.jsonl"), "input"),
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
    let go = include_str!("../fixtures/fuzz_seeds/FuzzParseConfig-159b86cba7016a58");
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

/// The levels of the first refused explosion. Under Miri few, which read: Miri takes tens of milliseconds for an event,
/// so no run of it ends that reaches the bound of 2,000,000 replayed events.
const EXPLOSIVE_LEVELS: usize = if cfg!(miri) { 3 } else { 10 };

/// Small expansions are read, large ones are refused: both reach the aliases.
#[rstest]
#[case::levels_2_fan_2(2, 2, true)]
// Miri runs two accepted cases: an attribute above a `#[case]` applies to that case only, one below
// the last case would apply to all of them
#[cfg_attr(miri, ignore = "slow under Miri; the other cases reach the same code")]
#[case::levels_4_fan_5(4, 5, true)]
#[case::levels_10_fan_5(EXPLOSIVE_LEVELS, 5, cfg!(miri))]
#[cfg_attr(miri, ignore = "slow under Miri; the other cases reach the same code")]
#[case::levels_11_fan_5(11, 5, false)]
fn an_alias_explosion_is_expanded_up_to_a_bound(
    #[case] levels: usize,
    #[case] fan: usize,
    #[case] accepted: bool,
) {
    let text = explosive(levels, fan);
    assert_eq!(read(text.clone()), accepted);
    if !accepted {
        let refusal = semaffore_testhelpers::flags(&text);
        assert!(matches!(&refusal, Err(ConfigError::Yaml(_))), "{refusal:?}");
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
    semaffore_testhelpers::damaged_text!(
        prop_oneof![prop::sample::select(seeds()), generated()],
        pieces
    )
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
    fn an_alias_explosion_is_bounded(levels in 1usize..if cfg!(miri) { 4 } else { 12 }, fan in 2usize..6) {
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

#[rstest]
#[case::lists("[")]
#[case::mappings("{a: ")]
#[case::block_lists("- ")]
#[case::explicit_keys("? ")]
#[cfg_attr(miri, ignore = "too large for Miri")]
fn a_nesting_of_the_longest_length_is_bounded(#[case] open: &str) {
    read(format!("f: {}", nested(open, NESTING_BYTES)));
}

/// The lines of a regression that are read. Under Miri the first few levels of the merge bomb: the whole of it replays
/// events up to the bound, which no run under Miri ends.
const REGRESSION_LINES: usize = if cfg!(miri) { 6 } else { usize::MAX };

#[rstest]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| {
        let lines: Vec<&str> = text.lines().take(REGRESSION_LINES).collect();
        lines.join("\n")
    }));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(
        accepted >= 5,
        "the fixtures are valid flag files: {accepted}"
    );
}
