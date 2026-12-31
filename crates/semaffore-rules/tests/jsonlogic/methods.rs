//! The methods of a compiled `JsonLogic` rule.

use rstest::rstest;
use semaffore_rules::jsonlogic::JsonLogic;
use semaffore_rules::{EvalContext, Match};
use serde_json::Map;

const PLAIN: &str = r#"{"==":[1,1]}"#;
const NESTED: &str = r#"{"and":[{"==":[1,1]},{"==":[2,2]}]}"#;

fn compiled(text: &str) -> JsonLogic {
    JsonLogic::compile(text).unwrap().0
}

#[rstest]
#[case::more_operators_more_nodes(PLAIN, NESTED)]
fn nodes(#[case] small: &str, #[case] large: &str) {
    assert!(compiled(small).nodes() < compiled(large).nodes());
}

#[rstest]
#[case::more_operators_more_weight(PLAIN, NESTED)]
fn weight(#[case] small: &str, #[case] large: &str) {
    assert!(compiled(small).weight() < compiled(large).weight());
}

#[rstest]
#[case::it_holds(PLAIN, Match::Yes)]
#[case::it_does_not(r#"{"==":[1,2]}"#, Match::No)]
fn evaluate_counted(#[case] text: &str, #[case] want: Match) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "u1", false);
    let rule = compiled(text);
    let (got, _usage) = rule.evaluate_counted(&ctx, &mut |_| Ok(Match::No));
    assert_eq!(got, Ok(want));
}
