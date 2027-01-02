//! `yaml::from_str`: scalar typing, the bounds and what an error may tell.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::{ConfigError, YamlFault, yaml};
use semaffore_testhelpers::{joined, word_of};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Typed {
    #[serde(default)]
    _count: u32,
    #[serde(default)]
    _mode: Option<Mode>,
}

#[derive(Debug, Deserialize)]
enum Mode {
    One,
}

fn refusal(text: &str) -> Option<(YamlFault, String)> {
    match yaml::from_str::<serde_json::Value>(text) {
        Err(ConfigError::Yaml(error)) => Some((error.fault(), error.to_string())),
        _ => None,
    }
}

#[rstest]
#[case::yes_is_text("yes", serde_json::json!("yes"))]
#[case::on_is_text("on", serde_json::json!("on"))]
#[case::leading_zero_is_octal("010", serde_json::json!(8))]
#[case::merge_key("{<<: {a: 1}, b: 2}", serde_json::json!({"a": 1, "b": 2}))]
#[case::empty("", serde_json::json!(null))]
fn reads_as(#[case] text: &str, #[case] want: serde_json::Value) {
    assert_eq!(yaml::from_str::<serde_json::Value>(text).ok(), Some(want));
}

/// The levels of the bomb above the first. Under Miri one, which reads: Miri takes tens of milliseconds for an event,
/// so no run of it ends that reaches the bound of 2,000,000 replayed events.
const LEVELS: u32 = if cfg!(miri) { 1 } else { 9 };

/// A list of lists of aliases, each level ten times the one before it.
fn alias_bomb() -> String {
    let level = |(below, level): (u32, u32)| {
        let items = vec![format!("*a{below}"); 10].join(", ");
        format!("a{level}: &a{level} [{items}]\n")
    };
    let first = "a0: &a0 [x, x, x, x, x, x, x, x, x, x]\n".to_owned();
    (0..LEVELS)
        .zip(1..=LEVELS)
        .map(level)
        .fold(first, |text, line| text + &line)
}

#[rstest]
#[case::alias_bomb(alias_bomb(), (!cfg!(miri)).then_some("too many aliases"))]
#[case::large_aliased_text(
    format!("a: &a {}\nb: [{}]\n", "x".repeat(1 << 20), ["*a"; 1000].join(", ")),
    Some("the document is too large")
)]
#[case::deep_flow("[".repeat(100_000), Some("nested too deeply"))]
#[case::deep_block("- ".repeat(100_000), Some("nested too deeply"))]
#[case::second_document("a: 1\n---\nb: 2\n".to_owned(), Some("more than one document"))]
#[case::written_twice("a: 1\na: 2\n".to_owned(), Some("a key is written twice"))]
fn refuses(#[case] text: String, #[case] want: Option<&str>) {
    let told = refusal(&text).map(|(fault, message)| {
        let words = message.split(" at line ").next().map(str::to_owned);
        (fault, words)
    });
    let want = want.map(|words| (YamlFault::Syntax, Some(words.to_owned())));
    assert_eq!(told, want);
}

fn told_of(text: &str) -> String {
    match yaml::from_str::<Typed>(text) {
        Err(error) => format!("{error} {error:?}"),
        Ok(read) => format!("read: {read:?}"),
    }
}

#[rstest]
#[case::wrong_type("_count: VALUE\n", "line 1")]
#[case::unknown_variant("_mode: VALUE\n", "line 1")]
#[case::unknown_field("VALUE: 1\n", "unknown field")]
#[case::neighbour_of_a_syntax_fault("a: VALUE\nb: [\n", "line")]
#[case::alias_without_anchor("a: *VALUE\n", "line 1")]
#[case::tag("_count: !VALUE 1x\n", "line 1")]
fn error_holds_no_value(#[case] shape: &str, #[case] still_told: &str) {
    let value = joined(&word_of("opaque sample value"));
    let told = told_of(&shape.replace("VALUE", &value));
    assert_eq!(
        (told.contains(&value), told.contains(still_told)),
        (false, true),
        "{told}"
    );
}

#[derive(Debug, Deserialize)]
struct Flag {
    variations: BTreeMap<String, bool>,
}

/// The flags of the large files. Under Miri a handful: it reads about a kilobyte a minute, and the size is what normal
/// builds test.
const LARGE: usize = if cfg!(miri) { 20 } else { 100_000 };

#[test]
fn a_large_file_of_flags_reads() {
    let flag = |n: u32| {
        format!(
            "flag-{n}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: 'a eq \"b\"', percentage: {{on: 10, off: 90}}}}\n  defaultRule: {{variation: off}}\n  metadata: {{owner: team, issue: {n}}}\n"
        )
    };
    let text: String = (0..u32::try_from(LARGE).expect("fits")).map(flag).collect();
    let read = yaml::from_str::<BTreeMap<String, Flag>>(&text);
    let sizes = read.map(|flags| {
        (
            flags.len(),
            flags.values().all(|flag| flag.variations.len() == 2),
        )
    });
    assert_eq!(sizes.ok(), Some((LARGE, true)));
}
