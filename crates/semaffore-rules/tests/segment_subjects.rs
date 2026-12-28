//! A `segment()` term whose attribute path goes through a value that is not an object asks for a missing subject
//! (semaphore `rules/parser/compiled.go`: a segment term never resolves its path in the evaluation).

#![cfg(test)]

use rstest::rstest;
use semaffore_rules::{
    EvalContext, EvalError, Match, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus,
};
use serde_json::{Map, Value, json};

/// Every subject that is there is a member; a missing one is not.
struct Everyone;

impl SegmentLookup for Everyone {
    fn answer(&self, _segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: if subject.is_some() {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            },
            status: SegmentStatus::Healthy,
        }
    }
}

#[rstest]
#[case::or_another_term(r#"company.id in segment("s") or plan eq "pro""#, Match::Yes)]
#[case::the_term_alone(r#"company.id in segment("s")"#, Match::No)]
#[case::and_another_term(r#"company.id in segment("s") and plan eq "pro""#, Match::No)]
#[case::under_not(r#"not (company.id in segment("s"))"#, Match::Yes)]
#[case::json_logic(r#"{"inSegment":[{"var":"company.id"},"s"]}"#, Match::No)]
#[case::json_logic_under_not(r#"{"!":[{"inSegment":[{"var":"company.id"},"s"]}]}"#, Match::Yes)]
fn a_segment_subject_behind_a_value_that_is_not_an_object_is_missing(
    #[case] rule: &str,
    #[case] want: Match,
    #[values(json!("acme"), json!(7), json!(["a"]))] company: Value,
) {
    let mut attributes = Map::new();
    attributes.insert("company".to_owned(), company);
    attributes.insert("plan".to_owned(), json!("pro"));
    let ctx = EvalContext::new(&attributes, "u", false);
    let got = Query::parse_rule(rule).unwrap().evaluate(&ctx, &Everyone);
    assert_eq!(got, Ok(want));
}

#[rstest]
#[case::eq(r#"company.id eq "x" or plan eq "pro""#)]
#[case::pr(r#"company.id pr or plan eq "pro""#)]
fn a_comparison_on_such_a_path_still_fails_the_rule(#[case] rule: &str) {
    let mut attributes = Map::new();
    attributes.insert("company".to_owned(), json!("acme"));
    attributes.insert("plan".to_owned(), json!("pro"));
    let ctx = EvalContext::new(&attributes, "u", false);
    let got = Query::parse_rule(rule).unwrap().evaluate(&ctx, &NoSegments);
    assert_eq!(got, Err(EvalError::NotAnObject));
}
