//! A name of the file that holds a character that does not print is told with it escaped.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::ConfigError;

// used by the library of this package
use jiff as _;
use proptest as _;
use semaffore_testhelpers as _;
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
