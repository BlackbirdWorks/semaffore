//! One table for each public function that reads a flag file.

use std::fmt::Write as _;

use rstest::rstest;
use semaffore_config::{ConfigError, Flags};
use semaffore_testhelpers::{flags, word_of};
use serde_json::{Value, json};

/// The number of flags and of unknown keys; none for a text that is refused.
#[rstest]
#[case::no_flag("{}", Some((0, 0)))]
#[case::an_empty_file("", Some((0, 0)))]
#[case::a_flag("f: {variations: {a: 1}}", Some((1, 0)))]
#[case::a_json_file("{\"f\": {\"variations\": {\"a\": 1}, \"extra\": 1}}", Some((1, 1)))]
#[case::an_unknown_key_is_no_error("f: {extra: 1}\ng: {}", Some((2, 1)))]
#[case::a_value_of_another_type("f: {targeting: 1}", None)]
#[case::a_boolean_written_as_a_word("f: {disable: yes}", None)]
#[case::a_boolean_in_quotes("f: {disable: \"true\"}", None)]
#[case::a_number_in_quotes("f: {defaultRule: {percentage: {a: \"50\"}}}", None)]
#[case::a_boolean_in_quotes_in_json("{\"f\": {\"disable\": \"true\"}}", None)]
#[case::a_second_document("f: {}\n---\ng: {}\n", None)]
#[case::a_flag_written_twice("f: {}\nf: {}\n", None)]
#[case::a_variation_written_twice("f: {variations: {a: 1, a: 2}}", None)]
#[case::a_flag_written_twice_in_json("{\"f\": {\"disable\": true}, \"f\": {}}", None)]
#[case::a_variation_written_twice_in_json("{\"f\": {\"variations\": {\"a\": 1, \"a\": 2}}}", None)]
#[case::a_percentage_written_twice_in_json(
    "{\"f\": {\"defaultRule\": {\"percentage\": {\"a\": 1, \"a\": 99}}}}",
    None
)]
#[case::no_yaml("f: [", None)]
fn from_yaml_noting(#[case] text: &str, #[case] want: Option<(usize, usize)>) {
    let got = Flags::from_yaml_noting(text).ok();
    assert_eq!(
        got.map(|(flags, unknown)| (flags.0.len(), unknown.count())),
        want
    );
}

#[rstest]
#[case::a_name_is_never_told(
    "f:\n  defaultRule: {extra: 1}\n  targeting: [{other: 1}]\n",
    &["f.defaultRule.<name not shown>", "f.targeting[0].<name not shown>"]
)]
#[case::in_a_json_file("{\"f\": {\"extra\": 1}}", &["f.<name not shown>"])]
fn from_yaml_noting_unknown_paths(#[case] text: &str, #[case] want: &[&str]) {
    let (_, unknown) = Flags::from_yaml_noting(text).unwrap();
    assert_eq!(unknown.paths(), want);
}

/// A number or boolean in a text field of a JSON file is its text, as in a YAML file.
#[rstest]
#[case::a_number("1", "1")]
#[case::a_fraction("1.10", "1.10")]
#[case::a_boolean("true", "true")]
#[case::text("\"1\"", "1")]
fn from_yaml_noting_text_fields_of_a_json_file(#[case] written: &str, #[case] want: &str) {
    let text = format!(
        "{{\"f\": {{\"variations\": {{\"a\": 1}}, \"defaultRule\": {{\"name\": {written}}}, \"version\": {written}}}}}"
    );
    let read = flags(&text).unwrap();
    let flag = &read.0["f"];
    let name = flag
        .default_rule
        .as_ref()
        .and_then(|rule| rule.name.as_deref());
    assert_eq!((name, flag.version.as_deref()), (Some(want), Some(want)));
}

/// The value of the variation `a` of the flag `f`.
#[rstest]
#[case::a_word_that_is_no_boolean("on", json!("on"))]
#[case::yes_is_text("yes", json!("yes"))]
#[case::a_boolean("true", json!(true))]
#[case::a_quoted_number("\"1.10\"", json!("1.10"))]
#[case::an_unquoted_version_is_a_number("1.10", json!(1.1))]
#[case::a_leading_zero_is_octal("010", json!(8))]
#[case::the_largest_unsigned("18446744073709551615", json!(u64::MAX))]
#[case::a_date_is_text("2001-01-01", json!("2001-01-01"))]
#[case::infinity_is_null(".inf", Value::Null)]
#[case::an_object("{k: [1, x]}", json!({"k": [1, "x"]}))]
#[case::a_number_key_is_text("{1: x}", json!({"1": "x"}))]
fn from_yaml_noting_variation_values(#[case] written: &str, #[case] want: Value) {
    let text = format!("f:\n  variations: {{a: {written}}}\n");
    let read = flags(&text).unwrap();
    let got = read.0["f"].variations().and_then(|all| all.get("a"));
    assert_eq!(got, Some(&want));
}

#[rstest]
#[case::merge_keys_shared_between_flags(
    "a: &a\n  variations: {x: 1}\n  defaultRule: {variation: x}\nb:\n  <<: *a\n  disable: true\n",
    &["a", "b"]
)]
#[case::keys_that_are_not_strings("123: {}\ntrue: {}\non: {}\n", &["123", "on", "true"])]
fn from_yaml_noting_flag_names(#[case] text: &str, #[case] want: &[&str]) {
    let read = flags(text).unwrap();
    let names: Vec<&str> = read.0.keys().map(String::as_str).collect();
    assert_eq!(names.as_slice(), want);
}

/// The levels of the bomb. Under Miri one, which reads: Miri takes tens of milliseconds for an event, so no run of it
/// ends that reaches the bound of 2,000,000 replayed events.
const LEVELS: u8 = if cfg!(miri) { 1 } else { 9 };

/// Each anchor repeats the one before it nine times.
fn alias_bomb() -> String {
    let mut text = "f:\n  metadata:\n    a0: &a0 [x, x, x, x, x, x, x, x, x]\n".to_owned();
    for level in 1..=LEVELS {
        let before = level.saturating_sub(1);
        let items = vec![format!("*a{before}"); 9].join(", ");
        writeln!(text, "    a{level}: &a{level} [{items}]").unwrap();
    }
    text
}

fn nested(levels: usize) -> String {
    format!(
        "f: {{metadata: {{a: {}{}}}}}\n",
        "[".repeat(levels),
        "]".repeat(levels)
    )
}

#[rstest]
#[case::an_alias_bomb(alias_bomb(), !cfg!(miri))]
#[case::nesting_over_the_bound(nested(70), true)]
#[case::json_nesting_over_the_bound(format!("{{\"f\": {}{}}}", "[".repeat(200), "]".repeat(200)), true)]
fn from_yaml_noting_bounds(#[case] text: String, #[case] refused: bool) {
    let got = Flags::from_yaml_noting(&text);
    assert_eq!(matches!(got, Err(ConfigError::Yaml(_))), refused, "{got:?}");
}

/// An error never holds the value it refuses, nor a line of the file.
#[rstest]
#[case::yaml("f:\n  disable: WORD\n")]
#[case::json("{\"f\": {\"disable\": \"WORD\"}}")]
#[case::a_syntax_error("f:\n  version: WORD\n  x: [\n")]
#[case::a_date("f: {experimentation: {start: WORD}}\n")]
#[case::a_choice("f: {defaultRule: {onError: WORD}}\n")]
fn from_yaml_noting_errors_hold_no_value(#[case] template: &str) {
    let word = word_of("held back");
    let error = Flags::from_yaml_noting(&template.replace("WORD", &word)).unwrap_err();
    let told = format!("{error} {error:?}");
    assert!(!told.contains(&word), "{told}");
}

#[rstest]
#[case::each_flag("a:\n  disable: true\nb: {}\n", &[("a", Some(1)), ("b", Some(3))])]
#[case::a_flag_that_is_not_written("a: {}\n", &[("b", None)])]
#[case::no_yaml("a: [\n", &[("a", None)])]
fn lines_of(#[case] text: &str, #[case] want: &[(&str, Option<usize>)]) {
    let got = Flags::lines_of(text, want.iter().map(|(flag, _)| *flag));
    let want: Vec<Option<usize>> = want.iter().map(|(_, line)| *line).collect();
    assert_eq!(got, want);
}

/// The flags of the large files. Under Miri a handful: it reads about a kilobyte a minute, and the size is what normal
/// builds test.
const LARGE: usize = if cfg!(miri) { 20 } else { 100_000 };

/// A large normal file is within the bounds of the reader, also when every flag merges one shared block.
#[rstest]
#[case::written_out("", "  variations: {on: true, off: false}\n", LARGE)]
#[case::one_shared_block(
    "shared: &v\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n",
    "  <<: *v\n",
    LARGE + 1
)]
fn from_yaml_noting_reads_a_large_file(
    #[case] first: &str,
    #[case] body: &str,
    #[case] want: usize,
) {
    let text = (0..LARGE).fold(first.to_owned(), |mut text, n| {
        writeln!(text, "f{n}:\n{body}  defaultRule: {{variation: on}}").expect("a string");
        text
    });
    let (read, _) = Flags::from_yaml_noting(&text).expect("the file reads");
    assert_eq!(read.0.len(), want);
}
