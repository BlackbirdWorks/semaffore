//! The id of a segment lookup: trimmed and lowercased as the segment says, and bounded after that. The wanted ids
//! are those of semaphore `resolver.KeyWithin` (`strings.TrimSpace`, `strings.ToLower`).

use rstest::rstest;
use semaffore_core::{Normalize, TooLong};

// ids as they are (`Normalize::None`)
#[rstest]
#[case::as_it_is("  Ab ", 8, Ok("  Ab "))]
#[case::exactly_the_limit("Ab", 2, Ok("Ab"))]
#[case::over_the_limit("Abc", 2, Err(TooLong))]
#[case::the_limit_counts_bytes("é", 1, Err(TooLong))]
#[case::no_limit("Abc", 0, Ok("Abc"))]
fn normalize_id(#[case] id: &str, #[case] max: usize, #[case] want: Result<&str, TooLong>) {
    assert_eq!(
        semaffore_core::normalize_id(Normalize::None, id, max),
        want.map(str::to_owned)
    );
}

#[rstest]
#[case::at_the_limit("ABCD", Ok("abcd"))]
#[case::already_lower_ascii("abcd", Ok("abcd"))]
#[case::already_lower_trimmed("  abc  ", Ok("abc"))]
#[case::already_lower_over_limit("abcde", Err(TooLong))]
#[case::one_over_the_limit("ABCDE", Err(TooLong))]
#[case::the_padding_is_trimmed_before_the_limit("  \u{2003}ABCD\t\n ", Ok("abcd"))]
// two Kelvin signs, 6 bytes
#[case::lowercasing_brings_it_under_the_limit_kelvin("\u{212a}\u{212a}", Ok("kk"))]
// two dotted capital I, 4 bytes, each lowers to i
#[case::lowercasing_brings_it_under_the_limit_dotted_i("\u{130}\u{130}", Ok("ii"))]
// two A with stroke, 4 bytes, each lowers to 3
#[case::lowercasing_brings_it_over_the_limit("\u{23a}\u{23a}", Err(TooLong))]
#[case::a_capital_sigma_at_the_end_of_a_word_is_not_the_final_form("ΟΣ", Ok("οσ"))]
#[case::next_line_and_no_break_space_are_padding("\u{85}\u{a0}ABCD\u{a0}\u{85}", Ok("abcd"))]
#[case::a_zero_width_space_is_not_padding("\u{200b}A", Ok("\u{200b}a"))]
// ids that need no change, which are not copied on the way
#[case::already_normalised("ab1", Ok("ab1"))]
#[case::already_normalised_but_padded(" ab1 ", Ok("ab1"))]
#[case::already_normalised_and_over_the_limit("abcde", Err(TooLong))]
#[case::one_capital_among_lower_case("abC", Ok("abc"))]
fn normalize_id_trim_lower(#[case] id: &str, #[case] want: Result<&str, TooLong>) {
    assert_eq!(
        semaffore_core::normalize_id(Normalize::TrimLower, id, 4),
        want.map(str::to_owned)
    );
}
