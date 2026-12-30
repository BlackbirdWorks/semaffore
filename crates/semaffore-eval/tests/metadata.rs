//! The metadata that an answer carries.

use rstest::rstest;
use semaffore_eval::AnswerMetadata;
use serde_json::{Value, json};

#[rstest]
#[case::no_entry(&[], "owner", &[], None)]
#[case::in_the_order_of_the_names(
    &[("tier", 1), ("owner", 2), ("Zone", 3)],
    "tier",
    &[("Zone", 3), ("owner", 2), ("tier", 1)],
    Some(1)
)]
#[case::a_name_that_is_not_there(&[("owner", 2)], "own", &[("owner", 2)], None)]
#[case::the_later_of_one_name(&[("owner", 1), ("owner", 2)], "owner", &[("owner", 2)], Some(2))]
fn answer_metadata(
    #[case] entries: &[(&str, i64)],
    #[case] asked: &str,
    #[case] want: &[(&str, i64)],
    #[case] want_asked: Option<i64>,
) {
    let held: AnswerMetadata = entries
        .iter()
        .map(|(name, value)| ((*name).to_owned(), json!(value)))
        .collect();

    let want: Vec<(&str, Value)> = want
        .iter()
        .map(|(name, value)| (*name, json!(value)))
        .collect();
    let got: Vec<(&str, Value)> = held
        .iter()
        .map(|(name, value)| (name, value.clone()))
        .collect();
    assert_eq!(got, want);
    assert_eq!(
        held.get(asked),
        want_asked.map(|value| json!(value)).as_ref()
    );
}
