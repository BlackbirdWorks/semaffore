//! The methods of a query and of what it answers.

use rstest::rstest;
use semaffore_rules::{
    EvalContext, EvalError, Match, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentStatus,
};
use serde_json::{Map, Value, json};
use std::cell::RefCell;

/// The subject of each lookup, in the order asked.
#[derive(Default)]
struct Seen(RefCell<Vec<Option<Value>>>);

impl SegmentLookup for Seen {
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        self.0.borrow_mut().push(subject.cloned());
        NoSegments.answer(segment, subject)
    }
}

#[rstest]
#[case::it_holds("n eq 3", Ok(Match::Yes))]
#[case::it_does_not("n eq 4", Ok(Match::No))]
fn evaluate(#[case] rule: &str, #[case] want: Result<Match, EvalError>) {
    let attributes = Map::from_iter([("n".to_owned(), json!(3))]);
    let ctx = EvalContext::new(&attributes, "u1", false);
    let query = Query::parse(rule).unwrap();
    assert_eq!(query.evaluate(&ctx, &NoSegments), want);
}

#[rstest]
#[case::no_term("a eq 1", &[])]
#[case::the_targeting_key(r#"targetingKey in segment("s")"#, &[Some("u1")])]
#[case::a_missing_attribute(r#"email in segment("s")"#, &[None])]
fn the_subject_of_each_segment_term(#[case] rule: &str, #[case] want: &[Option<&str>]) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "u1", false);
    let seen = Seen::default();
    Query::parse(rule).unwrap().evaluate(&ctx, &seen).unwrap();
    let want: Vec<Option<Value>> = want.iter().map(|w| w.map(Value::from)).collect();
    assert_eq!(seen.0.into_inner(), want);
}

#[rstest]
#[case::a_term(r#"targetingKey in segment("s")"#, true)]
#[case::no_term("a eq 1", false)]
fn has_segments(#[case] rule: &str, #[case] want: bool) {
    assert_eq!(Query::parse(rule).unwrap().has_segments(), want);
}

#[rstest]
#[case::yes(Match::Yes, Match::No)]
#[case::no(Match::No, Match::Yes)]
#[case::unknown_stays(Match::Unknown, Match::Unknown)]
fn not(#[case] given: Match, #[case] want: Match) {
    assert_eq!(given.not(), want);
}

#[rstest]
#[case::none(SegmentStatus::None, false)]
#[case::healthy(SegmentStatus::Healthy, false)]
#[case::stale(SegmentStatus::Stale, true)]
#[case::a_store_error(SegmentStatus::StoreError, true)]
#[case::not_configured(SegmentStatus::NotConfigured, true)]
fn reported(#[case] status: SegmentStatus, #[case] want: bool) {
    assert_eq!(status.reported().is_some(), want);
}

#[rstest]
#[case::one_comparison(r#"key eq "a""#, Match::No, 1)]
#[case::a_chain_each_term(r#"key eq "a" or n eq 3"#, Match::Yes, 3)]
#[case::a_term_that_is_not_needed(r#"n eq 3 or key eq "a""#, Match::Yes, 2)]
#[case::parentheses("not (n pr)", Match::No, 2)]
#[case::a_list_of_texts(r#"key in ["a", "b"]"#, Match::No, 3)]
#[case::a_list_of_whole_numbers("n in [1, 2, 3]", Match::Yes, 4)]
#[case::a_list_of_numbers("f in [1.5, 2.5]", Match::Yes, 3)]
#[case::a_long_text(r#"text co "y""#, Match::No, 101)]
fn evaluate_counted(#[case] text: &str, #[case] want: Match, #[case] steps: usize) {
    let long = "x".repeat(6_400);
    let attributes = json!({"text": long, "n": 3, "f": 1.5});
    let attributes = attributes.as_object().unwrap();
    let query = Query::parse(text).unwrap();
    let ctx = EvalContext::new(attributes, "user-1", false);
    let got = query.evaluate_counted(&ctx, &NoSegments);
    assert_eq!(got, (Ok(want), steps));
}
