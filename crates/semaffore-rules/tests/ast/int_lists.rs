//! `in` over a list answers what a walk over the list answers, whatever the order, size and repeats of it.

use proptest::prelude::*;
use rstest::rstest;
use semaffore_rules::{EvalContext, Match, NoSegments, Query};
use serde_json::{Value, json};

fn asked(query: &str, value: &Value) -> (Match, usize) {
    let query = Query::parse(query).unwrap();
    let attributes = json!({"id": value});
    let attributes = attributes.as_object().unwrap();
    let ctx = EvalContext::new(attributes, "user-1", false);
    let (got, steps) = query.evaluate_counted(&ctx, &NoSegments);
    (got.unwrap(), steps)
}

/// Written out of order; only an integer is in a list of integers, and every element is a step, repeats included.
#[rstest]
#[case::the_first_written("[30, 5, 7, 0]", json!(30), Match::Yes, 5)]
#[case::the_middle_written("[30, 5, 7, 0]", json!(7), Match::Yes, 5)]
#[case::the_last_written("[30, 5, 7, 0]", json!(0), Match::Yes, 5)]
#[case::below_all_of_them("[30, 5, 7]", json!(4), Match::No, 4)]
#[case::between_two_of_them("[30, 7]", json!(8), Match::No, 3)]
#[case::above_all_of_them("[30, 7]", json!(31), Match::No, 3)]
#[case::repeats("[2, 1, 2, 2, 1]", json!(2), Match::Yes, 6)]
#[case::zero_is_listed("[1, 0]", json!(0), Match::Yes, 3)]
#[case::the_largest_integer("[9223372036854775807, 1]", json!(i64::MAX), Match::Yes, 3)]
#[case::the_equal_decimal("[2, 1]", json!(1.0), Match::No, 3)]
#[case::the_equal_text("[2, 1]", json!("1"), Match::No, 3)]
#[case::a_boolean("[2, 1]", json!(true), Match::No, 3)]
#[case::an_object("[2, 1]", json!({"a": 1}), Match::No, 3)]
#[case::an_equal_decimal_in_a_list_of_decimals("[2.0, 1.0]", json!(1), Match::Yes, 3)]
fn a_value_against_a_written_list(
    #[case] list: &str,
    #[case] value: Value,
    #[case] want: Match,
    #[case] steps: usize,
) {
    assert_eq!(asked(&format!("id in {list}"), &value), (want, steps));
}

fn written<T: std::fmt::Display>(items: &[T]) -> String {
    let items: Vec<String> = items.iter().map(ToString::to_string).collect();
    format!("id in [{}]", items.join(", "))
}

const fn yes_or_no(found: bool) -> Match {
    if found { Match::Yes } else { Match::No }
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(256))]
    #[test]
    fn integers_answer_as_a_walk(list in prop::collection::vec(0_i64..16, 1..40), value in 0_i64..20) {
        let want = (yes_or_no(list.contains(&value)), list.len().saturating_add(1));

        prop_assert_eq!(asked(&written(&list), &json!(value)), want);
    }

    #[test]
    fn texts_answer_as_a_walk(list in prop::collection::vec("[aAbé]{0,3}", 1..40), value in "[aAbé]{0,3}") {
        let want = (yes_or_no(list.contains(&value)), list.len().saturating_add(1));
        let quoted: Vec<String> = list.iter().map(|item| format!("\"{item}\"")).collect();

        prop_assert_eq!(asked(&written(&quoted), &json!(value)), want);
    }
}
