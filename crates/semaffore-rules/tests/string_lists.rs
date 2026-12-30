//! `in` over a list of texts answers what a walk over the list answers, whatever the order, size and repeats of it.

#![cfg(test)]

use rstest::rstest;
use semaffore_rules::{
    CompareOp, EvalContext, Literal, Match, NoSegments, Node, ParseError, Query, StrList,
};
use serde_json::json;

fn asked(query: &Query, value: &str) -> (Match, usize) {
    let attributes = json!({"id": value});
    let attributes = attributes.as_object().unwrap();
    let ctx = EvalContext::new(attributes, "user-1", false);
    let (got, steps) = query.evaluate_counted(&ctx, &NoSegments);
    (got.unwrap(), steps)
}

/// Written out of order; every element is a step, repeats included.
#[rstest]
#[case::the_first_written(r#"["d", "a", "c", "b"]"#, "d", Match::Yes, 5)]
#[case::the_middle_written(r#"["d", "a", "c", "b"]"#, "c", Match::Yes, 5)]
#[case::the_last_written(r#"["d", "a", "c", "b"]"#, "b", Match::Yes, 5)]
#[case::before_all_of_them(r#"["d", "c", "b"]"#, "a", Match::No, 4)]
#[case::between_two_of_them(r#"["d", "a"]"#, "b", Match::No, 3)]
#[case::after_all_of_them(r#"["b", "a"]"#, "z", Match::No, 3)]
#[case::one_element(r#"["a"]"#, "a", Match::Yes, 2)]
#[case::repeats(r#"["b", "a", "b", "b", "a"]"#, "b", Match::Yes, 6)]
#[case::the_case_of_a_member(r#"["b", "A", "a"]"#, "A", Match::Yes, 4)]
#[case::another_case_is_no_member(r#"["b", "a"]"#, "A", Match::No, 3)]
#[case::an_empty_text_listed(r#"["b", ""]"#, "", Match::Yes, 3)]
#[case::an_empty_text_not_listed(r#"["b", "a"]"#, "", Match::No, 3)]
#[case::text_beyond_ascii(r#"["zz", "é", "e", "日本"]"#, "é", Match::Yes, 5)]
#[case::text_beyond_ascii_not_listed(r#"["zz", "é", "日本"]"#, "e", Match::No, 4)]
fn a_member_of_a_written_list(
    #[case] list: &str,
    #[case] value: &str,
    #[case] want: Match,
    #[case] steps: usize,
) {
    let query = Query::parse(&format!("id in {list}")).unwrap();

    assert_eq!(asked(&query, value), (want, steps));
}

/// The long list; under Miri a shorter one, as asking for each of 5000 elements does not end within the nightly job.
const LONG: usize = if cfg!(miri) { 200 } else { 5000 };

/// Every element of a list of each size is a member, and what lies beside an element is not.
#[rstest]
#[case::one(1)]
#[case::two(2)]
#[case::ten(10)]
#[case::a_hundred(100)]
#[case::long(LONG)]
fn every_element_is_a_member(#[case] size: usize) {
    let ids: Vec<String> = (0..size).rev().map(|at| format!("id-{at}")).collect();
    let text = ids.iter().map(|id| format!("\"{id}\"")).collect::<Vec<_>>();
    let query = Query::parse(&format!("id in [{}]", text.join(", "))).unwrap();

    for id in &ids {
        assert_eq!(asked(&query, id).0, Match::Yes, "{id}");
        assert_eq!(asked(&query, &format!("{id}x")).0, Match::No, "{id}x");
    }
}

/// A list built by hand in any order answers as a parsed one does.
#[rstest]
#[case::the_first_given("c", Match::Yes)]
#[case::the_middle_given("a", Match::Yes)]
#[case::the_last_given("b", Match::Yes)]
#[case::no_member("d", Match::No)]
fn a_list_built_unsorted(#[case] value: &str, #[case] want: Match) {
    let mut query = Query::parse(r#"id in ["x"]"#).unwrap();
    query.root = Node::Compare {
        path: vec!["id".to_owned()],
        op: CompareOp::In,
        value: Literal::Strs(StrList::from(vec!["c".into(), "a".into(), "b".into()])),
    };

    assert_eq!(asked(&query, value).0, want);
}

#[test]
fn an_empty_list_is_refused() {
    assert!(matches!(
        Query::parse("id in []"),
        Err(ParseError::Syntax { .. })
    ));
}
