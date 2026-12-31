//! The id of a segment lookup: trimmed and lowercased as the segment says, and bounded after that. The wanted ids
//! are those of semaphore `resolver.KeyWithin` (`strings.TrimSpace`, `strings.ToLower`).

use rstest::rstest;
use semaffore_core::{Normalize, TooLong, normalize_id};

#[rstest]
#[case::at_the_limit("ABCD", Ok("abcd"))]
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
fn trim_lower_bounds_the_id_as_it_is_looked_up(
    #[case] id: &str,
    #[case] want: Result<&str, TooLong>,
) {
    assert_eq!(
        normalize_id(Normalize::TrimLower, id, 4),
        want.map(str::to_owned)
    );
}
