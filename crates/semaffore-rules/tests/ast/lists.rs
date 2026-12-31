//! `StrList` and `IntList`: one table for each public method. Both types share the method names.

use rstest::rstest;
use semaffore_rules::{IntList, StrList};

fn texts(items: &[&str]) -> StrList {
    StrList::from(items.iter().map(|i| (*i).to_owned()).collect::<Vec<_>>())
}

#[rstest]
#[case::a_member(&["b", "a"], "a", true)]
#[case::another_case_of_letters(&["a"], "A", false)]
#[case::of_nothing(&[], "a", false)]
fn str_list_contains(#[case] items: &[&str], #[case] item: &str, #[case] want: bool) {
    assert_eq!(texts(items).contains(item), want);
}

#[rstest]
#[case::no_item(&[], 0)]
#[case::two_items(&["b", "a"], 2)]
fn str_list_len(#[case] items: &[&str], #[case] want: usize) {
    assert_eq!(texts(items).len(), want);
}

#[rstest]
#[case::no_item(&[], true)]
#[case::one_item(&["a"], false)]
fn str_list_is_empty(#[case] items: &[&str], #[case] want: bool) {
    assert_eq!(texts(items).is_empty(), want);
}

#[rstest]
#[case::a_member(&[3, 1], 1, true)]
#[case::not_a_member(&[3, 1], 2, false)]
#[case::of_nothing(&[], 0, false)]
fn int_list_contains(#[case] items: &[i64], #[case] item: i64, #[case] want: bool) {
    assert_eq!(IntList::from(items.to_vec()).contains(item), want);
}

#[rstest]
#[case::no_item(&[], 0)]
#[case::two_items(&[3, 1], 2)]
fn int_list_len(#[case] items: &[i64], #[case] want: usize) {
    assert_eq!(IntList::from(items.to_vec()).len(), want);
}

#[rstest]
#[case::no_item(&[], true)]
#[case::one_item(&[1], false)]
fn int_list_is_empty(#[case] items: &[i64], #[case] want: bool) {
    assert_eq!(IntList::from(items.to_vec()).is_empty(), want);
}
