//! Version comparisons of rules: the forms a rule and a context value may take.

#![cfg(test)]

use rstest::rstest;
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

#[rstest]
#[case::equal("v eq 1.2.3", "1.2.3", true)]
#[case::build_is_not_compared("v eq 1.2.3+a", "1.2.3+b", true)]
#[case::build_is_not_ordered("v gt 1.2.3+a", "1.2.3+b", false)]
#[case::numbers_not_texts("v gt 1.9.0", "1.10.0", true)]
#[case::a_pre_release_is_first("v lt 1.0.0", "1.0.0-rc.1", true)]
#[case::pre_releases_in_order("v gt 1.0.0-rc.2", "1.0.0-rc.10", true)]
#[case::a_leading_v_is_no_version("v ne 1.2.3", "v1.2.4", false)]
#[case::two_parts_are_no_version("v ne 1.2.3", "1.3", false)]
fn version_rules(#[case] rule: &str, #[case] value: &str, #[case] want: bool) {
    let attributes = Map::from_iter([("v".to_owned(), Value::from(value))]);
    let context = EvalContext::new(&attributes, "", false);
    let got = Query::parse(rule).unwrap().matches(&context);
    assert_eq!(got.unwrap_or(false), want);
}
