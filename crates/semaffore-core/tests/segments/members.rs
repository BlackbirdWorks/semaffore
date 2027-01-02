//! The ids of a set held in memory.

use std::collections::HashSet;

use proptest::collection::vec;
use proptest::prelude::{Strategy, any};
use proptest::{prop_oneof, proptest};
use rstest::rstest;
use semaffore_core::Members;

/// What a set of `ids` tells of itself and of `asked`.
#[derive(Debug, PartialEq, Eq)]
struct Told {
    ids: Vec<String>,
    len: usize,
    is_empty: bool,
    contains: bool,
}

#[rstest]
#[case::no_id(&[], "", &[], false)]
#[case::the_empty_id(&["", "a"], "", &["", "a"], true)]
#[case::an_id_twice(&["a", "b", "a"], "a", &["a", "b"], true)]
#[case::two_ids_in_a_row_are_no_id(&["ab", "cd"], "abcd", &["ab", "cd"], false)]
#[case::the_end_of_one_and_the_start_of_the_next(&["ab", "cd"], "bc", &["ab", "cd"], false)]
#[case::the_start_of_an_id(&["alice"], "ali", &["alice"], false)]
#[case::another_case(&["alice"], "Alice", &["alice"], false)]
#[case::ids_of_many_bytes_a_letter(&["zoë", "雪", "🦀"], "雪", &["zoë", "雪", "🦀"], true)]
#[case::a_part_of_a_letter_of_many_bytes(&["zoë"], "zo", &["zoë"], false)]
#[case::a_space_at_the_end(&["alice "], "alice", &["alice "], false)]
#[case::with_and_without_a_space(&["alice", "alice "], "alice ", &["alice", "alice "], true)]
#[case::a_nul_splits_no_id(&["a\0b"], "a", &["a\0b"], false)]
#[case::a_newline_splits_no_id(&["a\nb"], "b", &["a\nb"], false)]
#[case::separators_join_no_ids(&["a", "b"], "a,b", &["a", "b"], false)]
#[case::ids_of_separators_alone(&["\0", "\n", ",", "\t"], "\0", &["\0", "\t", "\n", ","], true)]
fn contains(
    #[case] ids: &[&str],
    #[case] asked: &str,
    #[case] want: &[&str],
    #[case] found: bool,
    #[values(false, true)] fitted: bool,
) {
    let built: Members = ids.iter().collect();
    let held = if fitted { built.fitted() } else { built };

    let told = Told {
        ids: sorted(&held),
        len: held.len(),
        is_empty: held.is_empty(),
        contains: held.contains(asked),
    };
    let want = Told {
        ids: want.iter().map(|id| (*id).to_owned()).collect(),
        len: want.len(),
        is_empty: want.is_empty(),
        contains: found,
    };
    assert_eq!(told, want);
}

// `added`: inserted one by one into a set of `a`.
#[rstest]
#[case::a_new_id("b", &["a", "b"])]
#[case::a_held_id("a", &["a"])]
#[case::the_empty_id("", &["", "a"])]
fn insert(#[case] added: &str, #[case] want: &[&str]) {
    let mut held: Members = std::iter::once("a").collect();

    held.insert(added);

    assert_eq!(sorted(&held), want);
}

#[rstest]
#[case::no_id(&[], 0)]
#[case::each_once(&["a", "b", "a"], 2)]
fn len(#[case] ids: &[&str], #[case] want: usize) {
    assert_eq!(ids.iter().collect::<Members>().len(), want);
}

#[rstest]
#[case::no_id(&[], true)]
#[case::the_empty_id_is_an_id(&[""], false)]
fn is_empty(#[case] ids: &[&str], #[case] want: bool) {
    assert_eq!(ids.iter().collect::<Members>().is_empty(), want);
}

#[rstest]
#[case::no_id(&[], &[])]
#[case::each_id_once(&["a", "a", "b"], &["a", "b"])]
fn iter(#[case] ids: &[&str], #[case] want: &[&str]) {
    let held: Members = ids.iter().collect();
    let mut told: Vec<&str> = held.iter().collect();
    told.sort_unstable();

    assert_eq!(told, want);
}

// A fitted set takes further ids as before.
#[rstest]
#[case::nothing_more(&[], &["a", "b"])]
#[case::one_more(&["c"], &["a", "b", "c"])]
fn fitted(#[case] more: &[&str], #[case] want: &[&str]) {
    let mut held = ["a", "b"].iter().collect::<Members>().fitted();

    held.extend(more);

    assert_eq!(sorted(&held), want);
}

#[rstest]
#[case::zero(0, &[])]
#[case::zero_with_inserts(0, &["b", "a"])]
#[case::preallocated(4, &["b", "a", "b"])]
fn with_capacity(#[case] cap: usize, #[case] ids: &[&str]) {
    let mut held = Members::with_capacity(cap);
    for id in ids {
        held.insert(id);
    }
    let mut want: Vec<String> = ids
        .iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .map(|id| (*id).to_owned())
        .collect();
    want.sort_unstable();
    assert_eq!(sorted(&held), want);
    for id in &want {
        assert!(held.contains(id));
    }
    assert!(!held.contains("absent"));
    let fitted = held.fitted();
    assert_eq!(sorted(&fitted), want);
    for id in &want {
        assert!(fitted.contains(id));
    }
}

#[rstest]
#[case::in_another_order(&["a", "b"], &["b", "a"], true)]
#[case::none_and_none(&[], &[], true)]
#[case::one_more(&["a"], &["a", "b"], false)]
#[case::one_given_twice(&["a", "b", "a"], &["b", "a"], true)]
#[case::the_empty_id_and_none(&[""], &[], false)]
#[case::a_space_at_the_end(&["a"], &["a "], false)]
#[case::one_other(&["a", "b"], &["a", "c"], false)]
#[case::the_same_text_cut_elsewhere(&["ab", "c"], &["a", "bc"], false)]
fn members_eq(#[case] one: &[&str], #[case] other: &[&str], #[case] want: bool) {
    let set = |ids: &[&str]| ids.iter().collect::<Members>();

    assert_eq!(set(one) == set(other), want);
}

#[rstest]
#[case::one(vec!["a".to_owned()])]
#[case::many((0..10_000).map(|n| format!("u-{n}")).collect())]
#[case::a_very_long_id(vec!["x".repeat(1 << 20), "x".repeat((1 << 20) - 1), "y".to_owned()])]
#[case::every_character_of_a_byte((0..=u8::MAX).map(|byte| char::from(byte).to_string()).collect())]
fn members_of_generated_ids(#[case] ids: Vec<String>) {
    let held = ids.iter().collect::<Members>().fitted();
    let mut want = ids.clone();
    want.sort_unstable();

    assert_eq!(sorted(&held), want);
    assert_eq!(held.len(), ids.len());
    assert!(ids.iter().all(|id| held.contains(id)));
    assert!(!held.contains("absent"));
    assert_eq!(held, ids.iter().rev().collect::<Members>());
}

/// The ids are user data and stay out of a log line.
#[rstest]
fn debug_shows_no_id() {
    let held: Members = std::iter::once("alice").collect();

    assert_eq!(format!("{held:?}"), "Members { len: 1, .. }");
}

fn sorted(held: &Members) -> Vec<String> {
    let mut ids: Vec<String> = held.iter().map(str::to_owned).collect();
    ids.sort_unstable();
    ids
}

/// Ids of a small alphabet, so that an id comes twice and one id is a part of another.
fn ids() -> impl Strategy<Value = Vec<String>> {
    vec(prop_oneof![any::<String>(), "[aA \0,é]{0,3}"], 0..200)
}

proptest! {
    #[test]
    fn a_set_answers_as_a_hash_set(ids in ids(), asked in ids()) {
        let held = ids.iter().collect::<Members>().fitted();
        let want: HashSet<String> = ids.iter().cloned().collect();

        assert_eq!(held.len(), want.len());
        assert!(ids.iter().chain(&asked).all(|id| held.contains(id) == want.contains(id)));
        let mut listed: Vec<String> = want.into_iter().collect();
        listed.sort_unstable();
        assert_eq!(sorted(&held), listed);
    }

    #[test]
    fn two_sets_are_equal_as_hash_sets_are(one in ids(), other in ids()) {
        let held = |ids: &[String]| ids.iter().collect::<Members>();
        let want = |ids: &[String]| ids.iter().cloned().collect::<HashSet<_>>();

        assert_eq!(held(&one) == held(&other), want(&one) == want(&other));
    }
}
