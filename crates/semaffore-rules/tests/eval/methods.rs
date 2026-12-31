//! The methods of a query and of what it answers.

use rstest::rstest;
use semaffore_rules::{EvalContext, EvalError, Match, NoSegments, Query, SegmentStatus};
use serde_json::{Map, Value, json};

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
fn subjects(#[case] rule: &str, #[case] want: &[Option<&str>]) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "u1", false);
    let got = Query::parse(rule).unwrap().subjects(&ctx);
    let want: Vec<Option<Value>> = want.iter().map(|w| w.map(Value::from)).collect();
    assert_eq!(got, want);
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
