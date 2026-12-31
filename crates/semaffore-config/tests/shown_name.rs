//! A name of the file that holds a character that does not print is told with it escaped.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError, Overrides, SetFile};
use semaffore_testhelpers::set_file_from_yaml;

// used by the library of this package
use jiff as _;
use proptest as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;
use yaml_serde as _;

#[rstest]
#[case::a_right_to_left_override("a\u{202e}b", "a\\u{202e}b")]
#[case::a_line_separator("a\u{2028}b", "a\\u{2028}b")]
#[case::a_control_character_is_left_out("a\tb", "ab")]
#[case::quotes_and_backslashes_stay("a\"b'c\\d é", "a\"b'c\\d é")]
#[case::a_thai_name_stays_readable("ชื่อ", "ชื่อ")]
#[case::a_hindi_name_stays_readable("हिन्दी", "हिन्दी")]
#[case::a_decomposed_accent_stays("cafe\u{301}", "cafe\u{301}")]
#[case::a_no_break_space_stays("a\u{a0}b", "a\u{a0}b")]
#[case::a_soft_hyphen_is_a_format_character("a\u{ad}b", "a\\u{ad}b")]
#[case::an_escape_sequence_loses_its_escape_character("a\u{1b}[31mb", "a[31mb")]
#[case::nothing("", "")]
// the count is of the characters of the name, before any is escaped
#[case::the_longest_that_is_shown_whole(&"a".repeat(64), &"a".repeat(64))]
#[case::a_longer_one_is_cut(&"a".repeat(100), &"a".repeat(64))]
#[case::characters_not_bytes(&"é".repeat(100), &"é".repeat(64))]
fn shown_name(#[case] input: &str, #[case] want: &str) {
    assert_eq!(semaffore_config::shown_name(input), want);
}

#[rstest]
#[case::an_escape_sequence("a\u{1b}[31mb", "a\\u{1b}[31mb")]
#[case::a_line_break("a\nb", "a\\nb")]
#[case::a_bidirectional_isolate("a\u{2066}b", "a\\u{2066}b")]
#[case::a_paragraph_separator("a\u{2029}b", "a\\u{2029}b")]
#[case::a_combining_mark_at_the_start("\u{301}a", "\u{301}a")]
#[case::thai_and_no_break_space("ชื่อ\u{a0}x", "ชื่อ\u{a0}x")]
fn printable(#[case] input: &str, #[case] want: &str) {
    assert_eq!(semaffore_config::printable(input), want);
}

/// The key that a refused one is told as.
fn refusal(key: &str) -> Option<String> {
    match semaffore_config::require_yaml(key) {
        Ok(()) => None,
        Err(ConfigError::NotSupported { key }) => Some(key),
        Err(other) => Some(format!("another error: {other}")),
    }
}

#[rstest]
#[case::yaml("a.yaml", true)]
#[case::yml("flags/a.yml", true)]
#[case::upper_case("A.YAML", true)]
#[case::json("a.json", false)]
#[case::toml("a.toml", false)]
#[case::no_extension("flags", false)]
#[case::only_the_folder_has_it("a.yaml/flags", false)]
#[case::nothing("", false)]
fn require_yaml(#[case] key: &str, #[case] read: bool) {
    let want = (!read).then(|| format!("{key} (only YAML is read)"));
    assert_eq!(refusal(key), want);
}

#[rstest]
fn a_refusal_of_the_start_tells_a_connection_name_that_does_not_print_by_its_place() {
    let text = "version: 2\nconnections:\n  \"a\u{202e}b\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: none, prefix: src/}\n";
    let error = Bootstrap::from_yaml_with(text, &Overrides::default())
        .err()
        .map_or_else(String::new, |error| error.to_string());
    assert_eq!(
        (
            error.contains('\u{202e}'),
            error.contains("connections.<name on line 3 column 3>: ")
        ),
        (false, true),
        "{error}"
    );
}

/// semaphore `validate` walks the names of a block sorted, so that is the order they are told in.
#[rstest]
fn refused_names_are_told_in_the_order_of_the_names() {
    let text = "version: 2\nconnections:\n  Zed: {type: file, path: .}\n  Abc: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: Zed, prefix: flagsets/}\n";
    let told = Bootstrap::from_yaml_with(text, &Overrides::default())
        .unwrap_err()
        .to_string();
    let second = told.find("<name on line 4 column 3>");
    let first = told.find("<name on line 3 column 3>");
    assert!(second.is_some() && second < first, "{told}");
}

/// A `connection` that a merge key brings in is told by where it is written.
#[rstest]
#[case::one_mapping("*base")]
#[case::a_list_of_mappings("[*base]")]
#[case::a_merge_of_a_merge("&next {<<: *base}")]
fn a_merged_connection_is_told_by_its_line(#[case] merged: &str) {
    let text = format!(
        "segments:\n  - &base\n    connection: elsewhere\n    key: s.yaml\nflags:\n  - {{<<: {merged}, key: a.yaml}}\n"
    );
    let mut set = set_file_from_yaml(&text).unwrap();
    let entries = set.flags.iter_mut().enumerate();
    let entries = entries.map(|(at, entry)| ("flags", at, entry));
    SetFile::tell_undeclared(&text, entries, |name| name == "files");
    assert_eq!(
        set.flags[0].connection.as_deref(),
        Some("<name on line 3 column 17>")
    );
}
