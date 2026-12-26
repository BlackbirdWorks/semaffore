//! A `segment()` term whose attribute path goes through a value that is not an object asks for a missing subject
//! (semaphore `rules/parser/compiled.go`: a segment term never resolves its path in the evaluation).

#![cfg(test)]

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

#[test]
fn a_segment_subject_behind_a_value_that_is_not_an_object_is_missing() {
    let rows = [
        (r#"company.id in segment("s") or plan eq "pro""#, Match::Yes),
        (r#"company.id in segment("s")"#, Match::No),
        (r#"company.id in segment("s") and plan eq "pro""#, Match::No),
        (r#"not (company.id in segment("s"))"#, Match::Yes),
        (r#"{"inSegment":[{"var":"company.id"},"s"]}"#, Match::No),
        (
            r#"{"!":[{"inSegment":[{"var":"company.id"},"s"]}]}"#,
            Match::Yes,
        ),
    ];
    for company in [json!("acme"), json!(7), json!(["a"])] {
        let mut attributes = Map::new();
        attributes.insert("company".to_owned(), company.clone());
        attributes.insert("plan".to_owned(), json!("pro"));
        let ctx = EvalContext::new(&attributes, "u", false);
        for (rule, want) in rows {
            let got = Query::parse_rule(rule).unwrap().evaluate(&ctx, &Everyone);
            assert_eq!(got, Ok(want), "{company}: {rule}");
        }
    }
}

#[test]
fn a_comparison_on_such_a_path_still_fails_the_rule() {
    let mut attributes = Map::new();
    attributes.insert("company".to_owned(), json!("acme"));
    attributes.insert("plan".to_owned(), json!("pro"));
    let ctx = EvalContext::new(&attributes, "u", false);
    for rule in [
        r#"company.id eq "x" or plan eq "pro""#,
        r#"company.id pr or plan eq "pro""#,
    ] {
        let got = Query::parse_rule(rule).unwrap().evaluate(&ctx, &NoSegments);
        assert_eq!(got, Err(EvalError::NotAnObject), "{rule}");
    }
}
