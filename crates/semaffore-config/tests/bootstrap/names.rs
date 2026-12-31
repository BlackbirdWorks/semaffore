//! The name rule of flag sets, connections and segments.

use rstest::rstest;

#[rstest]
#[case::a_letter("a", true)]
#[case::letters_digits_and_hyphens("a-1-b", true)]
#[case::the_longest(&"a".repeat(63), true)]
#[case::too_long(&"a".repeat(64), false)]
#[case::nothing("", false)]
#[case::a_digit_first("1a", false)]
#[case::a_hyphen_first("-a", false)]
#[case::upper_case("Cache", false)]
#[case::an_underscore("a_b", false)]
#[case::the_public_flag_set("@public", false)]
#[case::not_ascii("é", false)]
fn valid_name(#[case] name: &str, #[case] want: bool) {
    assert_eq!(semaffore_config::valid_name(name), want);
}
