//! The number literals of a rule.

use rstest::rstest;

#[rstest]
#[case::in_a_list_not_in_names_or_texts(
    r#"sku-7 in [1, -2] or v gt 1.2.3 or n eq "4""#,
    &["1", "-2"]
)]
#[case::in_json_logic(r#"{">": [{"var": "5"}, 6e2]}"#, &["6e2"])]
#[case::none(r#"a eq "b""#, &[])]
fn number_literals(#[case] query: &str, #[case] want: &[&str]) {
    assert_eq!(semaffore_rules::number_literals(query), want);
}
