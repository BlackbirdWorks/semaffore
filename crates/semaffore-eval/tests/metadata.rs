//! The metadata that an answer carries.

use rstest::rstest;
use semaffore_eval::AnswerMetadata;
use serde_json::{Value, json};

fn held(entries: &[(&str, i64)]) -> AnswerMetadata {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_owned(), json!(value)))
        .collect()
}

#[rstest]
#[case::no_entry(&[], "owner", None)]
#[case::in_the_order_of_the_names(&[("tier", 1), ("owner", 2), ("Zone", 3)], "tier", Some(1))]
#[case::a_name_that_is_not_there(&[("owner", 2)], "own", None)]
#[case::the_later_of_one_name(&[("owner", 1), ("owner", 2)], "owner", Some(2))]
fn get(#[case] entries: &[(&str, i64)], #[case] asked: &str, #[case] want: Option<i64>) {
    let want = want.map(|value| json!(value));
    assert_eq!(held(entries).get(asked), want.as_ref());
}

#[rstest]
#[case::no_entry(&[], &[])]
#[case::in_the_order_of_the_names(
    &[("tier", 1), ("owner", 2), ("Zone", 3)],
    &[("Zone", 3), ("owner", 2), ("tier", 1)]
)]
#[case::a_name_that_is_not_there(&[("owner", 2)], &[("owner", 2)])]
#[case::the_later_of_one_name(&[("owner", 1), ("owner", 2)], &[("owner", 2)])]
fn iter(#[case] entries: &[(&str, i64)], #[case] want: &[(&str, i64)]) {
    let want: Vec<(&str, Value)> = want
        .iter()
        .map(|(name, value)| (*name, json!(value)))
        .collect();
    let held = held(entries);
    let got: Vec<(&str, Value)> = held
        .iter()
        .map(|(name, value)| (name, value.clone()))
        .collect();
    assert_eq!(got, want);
}

fn held_values(entries: &Value) -> AnswerMetadata {
    entries.as_object().cloned().into_iter().flatten().collect()
}

// what is left out of an answer: a value that is not a scalar
#[rstest]
#[case::no_entry(json!({}), true)]
#[case::scalars(json!({"a": true, "b": "text", "c": 1.5}), true)]
#[case::a_list_among_scalars(json!({"a": 1, "b": [1]}), false)]
#[case::an_object_among_scalars(json!({"a": 1, "b": {}}), false)]
#[case::a_null_among_scalars(json!({"a": 1, "b": null}), false)]
fn all_scalar(#[case] entries: Value, #[case] want: bool) {
    assert_eq!(held_values(&entries).all_scalar(), want);
}

// what is left out of an answer that must not be cached: either spelling of the key
#[rstest]
#[case::no_entry(json!({}), false)]
#[case::another_name(json!({"cacheable": true}), false)]
#[case::the_key(json!({"a": 1, "semaphore_cacheable": true}), true)]
#[case::the_legacy_key(json!({"a": 1, "gofeatureflag_cacheable": true}), true)]
fn has_cacheable(#[case] entries: Value, #[case] want: bool) {
    assert_eq!(held_values(&entries).has_cacheable(), want);
}
