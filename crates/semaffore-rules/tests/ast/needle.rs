//! `Needle::is_in`, and `co` rules through their searcher.

use rstest::rstest;
use semaffore_rules::{EvalContext, Match, Needle, NoSegments, Query};

#[rstest]
#[case::at_the_start("abc", "abcdef", true)]
#[case::at_the_end("def", "abcdef", true)]
#[case::absent("xyz", "abcdef", false)]
#[case::longer_than_the_text("abcdef", "abc", false)]
#[case::empty_needle("", "abc", true)]
#[case::empty_both("", "", true)]
#[case::other_case("ABC", "abc", false)]
#[case::more_than_a_register(
    "needle",
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaneedle",
    true
)]
#[case::multibyte("é☃", "aé☃b", true)]
fn is_in(#[case] needle: &str, #[case] text: &str, #[case] want: bool) {
    assert_eq!(Needle::from(needle).is_in(text), want);
}

#[rstest]
#[case::ascii_attribute_in_capitals(r#"name co "bet""#, "AlphaBETa", Match::Yes)]
#[case::literal_in_capitals(r#"name co "BET""#, "alphabeta", Match::Yes)]
#[case::folded_rune_by_rune(r#"name co "ς""#, "ΟΔΟΣ", Match::No)]
#[case::non_ascii(r#"name co "δοσ""#, "ΟΔΟΣ", Match::Yes)]
#[case::dotted_capital_i(r#"name co "i""#, "\u{130}", Match::Yes)]
#[case::miss(r#"name co "gamma""#, "alphabeta", Match::No)]
fn co(#[case] rule: &str, #[case] value: &str, #[case] want: Match) {
    let attributes = serde_json::Map::from_iter([("name".to_owned(), value.into())]);
    let ctx = EvalContext::new(&attributes, "user-1", false);
    let query = Query::parse(rule).map(|query| query.evaluate(&ctx, &NoSegments));
    assert_eq!(query, Ok(Ok(want)));
}
