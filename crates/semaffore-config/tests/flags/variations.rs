//! One table for each public method of the variations.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::Variations;
use yaml_serde::Value;

/// Variations named as the letters of `names`, each with its place of writing as its value.
fn variations(names: &str) -> Variations {
    let entries = names.chars().zip(0_i64..);
    Variations::from(
        entries
            .map(|(name, value)| (name.to_string(), value.into()))
            .collect::<BTreeMap<_, _>>(),
    )
}

#[rstest]
#[case::a_held_name("ba", "a", Some(1))]
#[case::another_held_name("ba", "b", Some(0))]
#[case::a_name_that_is_not_held("ba", "c", None)]
#[case::of_none("", "a", None)]
fn get(#[case] held: &str, #[case] name: &str, #[case] want: Option<i64>) {
    assert_eq!(variations(held).get(name).and_then(Value::as_i64), want);
}

#[rstest]
#[case::the_first_of_the_names("cab", "a", Some(0))]
#[case::the_last_of_the_names("cab", "c", Some(2))]
#[case::a_name_that_is_not_held("cab", "d", None)]
#[case::of_none("", "a", None)]
fn position(#[case] held: &str, #[case] name: &str, #[case] want: Option<usize>) {
    assert_eq!(variations(held).position(name), want);
}

#[rstest]
#[case::held("ab", "b", true)]
#[case::not_held("ab", "c", false)]
#[case::of_none("", "", false)]
fn contains_key(#[case] held: &str, #[case] name: &str, #[case] want: bool) {
    assert_eq!(variations(held).contains_key(name), want);
}

#[rstest]
#[case::in_the_order_of_the_names("cab", &[("a", 1), ("b", 2), ("c", 0)])]
#[case::of_none("", &[])]
fn iter(#[case] held: &str, #[case] want: &[(&str, i64)]) {
    let held = variations(held);
    let got: Vec<(&str, i64)> = held
        .iter()
        .map(|(name, value)| (name, value.as_i64().unwrap_or(-1)))
        .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::in_the_order_of_the_names("cab", &[1, 2, 0])]
#[case::of_none("", &[])]
fn values(#[case] held: &str, #[case] want: &[i64]) {
    let held = variations(held);
    let got: Vec<i64> = held.values().filter_map(Value::as_i64).collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::none("", 0)]
#[case::one("a", 1)]
#[case::three("cab", 3)]
#[case::a_name_twice_is_one("aa", 1)]
fn len(#[case] held: &str, #[case] want: usize) {
    assert_eq!(variations(held).len(), want);
}

#[rstest]
#[case::none("", true)]
#[case::one("a", false)]
fn is_empty(#[case] held: &str, #[case] want: bool) {
    assert_eq!(variations(held).is_empty(), want);
}
