//! The steps of a query ([`Query::evaluate_counted`]): they grow with what the evaluation reads.

use semaffore_rules::{EvalContext, Match, NoSegments, Query};
use serde_json::json;

#[test]
fn the_steps_of_a_query_grow_with_the_work_it_takes() {
    let long = "x".repeat(6_400);
    let attributes = json!({"text": long, "n": 3, "f": 1.5});
    let attributes = attributes.as_object().unwrap();
    let cases = [
        ("one comparison", r#"key eq "a""#, Match::No, 1),
        (
            "a chain, each term",
            r#"key eq "a" or n eq 3"#,
            Match::Yes,
            3,
        ),
        (
            "a term that is not needed",
            r#"n eq 3 or key eq "a""#,
            Match::Yes,
            2,
        ),
        ("parentheses", "not (n pr)", Match::No, 2),
        ("a list of texts", r#"key in ["a", "b"]"#, Match::No, 3),
        ("a list of whole numbers", "n in [1, 2, 3]", Match::Yes, 4),
        ("a list of numbers", "f in [1.5, 2.5]", Match::Yes, 3),
        ("a long text", r#"text co "y""#, Match::No, 101),
    ];
    for (name, text, want, steps) in cases {
        let query = Query::parse(text).unwrap();
        let ctx = EvalContext::new(attributes, "user-1", false);
        let got = query.evaluate_counted(&ctx, &NoSegments);
        assert_eq!(got, (Ok(want), steps), "{name}");
    }
}
