//! `Queries`: one table for each public method.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::Flags;
use semaffore_eval::Queries;

/// A flag whose rule asks `query`, and one with a step that asks `later`.
fn flags(query: &str, later: &str) -> Flags {
    let yaml = format!(
        "f:\n  variations: {{a: 1}}\n  targeting: [{{query: '{query}', variation: a}}]\n  defaultRule: {{variation: a}}\n  \
         scheduledRollout: [{{date: 2030-01-01T00:00:00Z, targeting: [{{query: '{later}', variation: a}}]}}]\n"
    );
    Flags::from_yaml_noting(&yaml).unwrap().0
}

fn queries(query: &str, later: &str) -> Queries {
    Queries::for_flags(flags(query, later).0.values())
}

// `want`: the texts parsed
#[rstest]
#[case::a_rule_and_a_step("a eq 1", "b eq 1", 2)]
#[case::one_text_twice("a eq 1", "a eq 1", 1)]
#[case::a_blank_query_is_none("  ", "b eq 1", 1)]
fn for_flags(#[case] query: &str, #[case] later: &str, #[case] want: usize) {
    assert_eq!(queries(query, later).parses(), want);
}

#[rstest]
#[case::a_rule("a eq 1", true)]
#[case::a_step("b eq 1", true)]
#[case::with_blanks_around("  a eq 1 ", true)]
#[case::a_text_that_no_rule_has("c eq 1", false)]
fn get(#[case] text: &str, #[case] want: bool) {
    assert_eq!(queries("a eq 1", "b eq 1").get(text).is_some(), want);
}

#[rstest]
#[case::no_segment("a eq 1", "b eq 1", 0)]
#[case::of_a_rule_and_of_a_step(r#"k in segment("x")"#, r#"k in segment("y")"#, 2)]
#[case::without_repeats(r#"k in segment("x")"#, r#"k in segment("x") and a eq 1"#, 1)]
fn segment_terms(#[case] query: &str, #[case] later: &str, #[case] want: usize) {
    let flags = flags(query, later);
    let queries = Queries::for_flags(flags.0.values());
    assert_eq!(queries.segment_terms(&flags.0["f"]).len(), want);
}

#[rstest]
#[case::another_text("c eq 1", true)]
#[case::a_text_both_have("a eq 1", false)]
fn merge(#[case] other: &str, #[case] added: bool) {
    let mut merged = queries("a eq 1", "b eq 1");
    merged.merge(&queries(other, other));
    assert_eq!((merged.get(other).is_some(), merged.parses()), (true, 2));
    assert_eq!(queries("a eq 1", "b eq 1").get(other).is_none(), added);
}

#[rstest]
#[case::an_empty_set(None, 0)]
#[case::a_set_of_two(Some(("a eq 1", "b eq 1")), 2)]
#[case::a_text_that_does_not_parse_is_counted(Some(("a eq", "b eq 1")), 2)]
fn parses(#[case] texts: Option<(&str, &str)>, #[case] want: usize) {
    let set = texts.map_or_else(Queries::default, |(query, later)| queries(query, later));
    assert_eq!(set.parses(), want);
}
