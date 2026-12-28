//! The steps of a query ([`Query::evaluate_counted`]): they grow with what the evaluation reads.

use rstest::rstest;
use semaffore_rules::{EvalContext, Match, NoSegments, Query};
use serde_json::json;

#[rstest]
#[case::one_comparison(r#"key eq "a""#, Match::No, 1)]
#[case::a_chain_each_term(r#"key eq "a" or n eq 3"#, Match::Yes, 3)]
#[case::a_term_that_is_not_needed(r#"n eq 3 or key eq "a""#, Match::Yes, 2)]
#[case::parentheses("not (n pr)", Match::No, 2)]
#[case::a_list_of_texts(r#"key in ["a", "b"]"#, Match::No, 3)]
#[case::a_list_of_whole_numbers("n in [1, 2, 3]", Match::Yes, 4)]
#[case::a_list_of_numbers("f in [1.5, 2.5]", Match::Yes, 3)]
#[case::a_long_text(r#"text co "y""#, Match::No, 101)]
fn the_steps_of_a_query_grow_with_the_work_it_takes(
    #[case] text: &str,
    #[case] want: Match,
    #[case] steps: usize,
) {
    let long = "x".repeat(6_400);
    let attributes = json!({"text": long, "n": 3, "f": 1.5});
    let attributes = attributes.as_object().unwrap();
    let query = Query::parse(text).unwrap();
    let ctx = EvalContext::new(attributes, "user-1", false);
    let got = query.evaluate_counted(&ctx, &NoSegments);
    assert_eq!(got, (Ok(want), steps));
}
