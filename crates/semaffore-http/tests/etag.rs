//! The rows of `TestMatches` and `TestMatchesAny` of `huma-middleware` (`middleware/etag/etag_test.go`).

use rstest::rstest;
use semaffore_http::{etag_matches, etag_matches_any};

const TAG: &str = "\"12-abc\"";
const TAG_A: &str = "\"a\"";
const TAG_B: &str = "\"b\"";
const TAG_V1: &str = "\"v1\"";
const TAG_COMMA: &str = "\"a,b\"";

#[rstest]
#[case::same_strong_tag(TAG, TAG, true)]
#[case::weak_request_tag("W/\"12-abc\"", TAG, true)]
#[case::weak_response_tag(TAG, "W/\"12-abc\"", true)]
#[case::list_tag_last(format!("\"a\", {TAG}"), TAG, true)]
#[case::list_no_spaces(format!("\"a\",{TAG},\"b\""), TAG, true)]
#[case::list_weak_tag_among_others(format!("\"a\" , W/{TAG}"), TAG, true)]
#[case::star("*", TAG, true)]
#[case::star_in_a_list("\"a\", *", TAG, true)]
#[case::other_tag("\"other\"", TAG, false)]
#[case::list_without_the_tag("\"a\", \"b\"", TAG, false)]
#[case::tag_without_quotes("12-abc", TAG, false)]
#[case::empty_header("", TAG, false)]
#[case::empty_items(",,", TAG, false)]
#[case::comma_inside_the_tag(TAG_COMMA, TAG_COMMA, true)]
#[case::comma_inside_the_tag_in_a_list("\"x\", W/\"a,b\", \"y\"", TAG_COMMA, true)]
#[case::fragment_of_a_tag_with_a_comma(TAG_COMMA, TAG_A, false)]
#[case::star_inside_a_quoted_tag_is_no_wildcard("\"a,*,b\"", TAG_V1, false)]
#[case::star_as_a_tag_is_no_wildcard("\"*\"", TAG_V1, false)]
#[case::quote_that_is_never_closed("\"x, v1", TAG_V1, false)]
#[case::tag_after_an_unquoted_item(format!("abc , {TAG_V1}"), TAG_V1, true)]
#[case::weak_prefix_alone("W/", TAG_V1, false)]
#[case::quote_never_closed_after_a_match(format!("{TAG_V1}, \"x"), TAG_V1, true)]
#[case::junk_after_a_tag(format!("\"a\"x, {TAG_V1}"), "\"a\"x", false)]
#[case::junk_after_a_tag_the_next_item(format!("\"a\"x, {TAG_V1}"), TAG_V1, true)]
#[case::tabs_around_the_items(format!("\t{TAG_V1}\t,\t{TAG_A}"), TAG_A, true)]
#[case::other_white_space_is_no_separator("\u{a0}*", TAG_V1, false)]
#[case::a_million_quotes("\"".repeat(1 << 20), TAG_V1, false)]
#[case::a_million_unterminated_items("\"a".repeat(1 << 19), TAG_V1, false)]
#[case::a_million_commas(",".repeat(1 << 20) + TAG_V1, TAG_V1, true)]
#[case::a_million_junk_items("\"a\"x,".repeat(1 << 18) + TAG_V1, TAG_V1, true)]
fn matches_reads_a_value_as_go_does(
    #[case] if_none_match: impl AsRef<[u8]>,
    #[case] tag: &str,
    #[case] want: bool,
) {
    assert_eq!(etag_matches(if_none_match.as_ref(), tag.as_bytes()), want);
}

/// 1000 lines of 8 KB, each a list of tags of which none matches; the last line ends with `last`.
fn huge_lines(last: &str) -> Vec<String> {
    let filler = "\"a\", ".repeat((8 << 10) / 5);
    let mut lines = vec![format!("{filler}\"b\""); 999];
    lines.push(filler + last);
    lines
}

#[rstest]
#[case::one_line_the_tag(vec![TAG.to_owned()], true)]
#[case::two_lines_the_tag_on_the_second(vec![TAG_A.to_owned(), TAG.to_owned()], true)]
#[case::two_lines_a_list_on_the_second(vec![TAG_A.to_owned(), "\"b\", \"12-abc\"".to_owned()], true)]
#[case::two_lines_star_on_the_first(vec!["*".to_owned(), TAG_A.to_owned()], true)]
#[case::two_lines_no_match(vec![TAG_A.to_owned(), TAG_B.to_owned()], false)]
#[case::no_line(Vec::new(), false)]
#[case::a_thousand_lines_of_8_kb_no_member_matches(huge_lines("\"x\""), false)]
#[case::a_thousand_lines_of_8_kb_the_last_has_the_tag(huge_lines(TAG), true)]
fn matches_any_reads_the_lines_as_one_list(#[case] lines: Vec<String>, #[case] want: bool) {
    let got = etag_matches_any(lines.iter().map(String::as_bytes), TAG.as_bytes());
    assert_eq!(got, want);
}
