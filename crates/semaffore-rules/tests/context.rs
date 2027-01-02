//! `EvalContext`: one table for each public method.

#![cfg(test)]

use rstest::rstest;
use semaffore_rules::EvalContext;
use serde_json::{Map, Value};

fn map(value: Option<&str>) -> Map<String, Value> {
    value
        .into_iter()
        .map(|value| ("plan".to_owned(), Value::from(value)))
        .collect()
}

#[rstest]
#[case::a_named_user("u1", false)]
#[case::an_anonymous_user("u2", true)]
#[case::no_key("", false)]
fn new(#[case] key: &str, #[case] anonymous: bool) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, key, anonymous);
    assert_eq!((ctx.key, ctx.anonymous), (key, anonymous));
}

#[rstest]
#[case::the_enrichment_wins(Some("free"), Some("paid"), Some("paid"))]
#[case::the_enrichment_alone(None, Some("paid"), Some("paid"))]
#[case::an_empty_enrichment(Some("free"), None, Some("free"))]
fn with_enrichment(
    #[case] request: Option<&str>,
    #[case] added: Option<&str>,
    #[case] want: Option<&str>,
) {
    let (attributes, enrichment) = (map(request), map(added));
    let ctx = EvalContext::new(&attributes, "u1", false).with_enrichment(&enrichment);
    assert_eq!(ctx.attribute("plan"), want.map(Value::from).as_ref());
}

#[rstest]
#[case::of_the_request("plan", 0, Some("free"))]
#[case::a_name_that_is_not_there("team", 0, None)]
#[case::a_name_as_long_as_one_that_is_there("seat", 0, None)]
#[case::among_many_keys("plan", 40, Some("free"))]
#[case::not_among_many_keys("team", 40, None)]
fn attribute(#[case] name: &str, #[case] others: usize, #[case] want: Option<&str>) {
    let mut attributes = map(Some("free"));
    attributes.extend((0..others).map(|n| (format!("other{n}"), Value::from(n))));
    let ctx = EvalContext::new(&attributes, "u1", false);
    assert_eq!(ctx.attribute(name), want.map(Value::from).as_ref());
}
