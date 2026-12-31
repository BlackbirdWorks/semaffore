//! `PreparedFlag`: one table for each public method.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::Flag;
use semaffore_eval::{PreparedFlag, Queries};

/// A flag with a step at each of the seconds 10, 20, 30, 40 and 50.
const SCHEDULED: &str = include_str!("fixtures/prepared/scheduled.yaml");
const PLAIN: &str = "f: {variations: {a: 1}, defaultRule: {variation: a}}";
const SEGMENTED: &str = "f: {variations: {a: 1}, targeting: [{query: 'k in segment(\"x\")', variation: a}], \
    defaultRule: {variation: a}}";

fn second(of: i64) -> i128 {
    i128::from(of).saturating_mul(1_000_000_000)
}

fn parsed(yaml: &str) -> Flag {
    semaffore_testhelpers::flags(yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap()
}

fn at(yaml: &str, now: i64) -> PreparedFlag {
    let flag = parsed(yaml);
    let queries = Queries::for_flags([&flag]);
    PreparedFlag::new_at(flag, &queries, second(now))
}

// `want`: stages held and steps applied to build them
#[rstest]
#[case::no_schedule(PLAIN, 0, (0, 0))]
#[case::before_the_first_date(SCHEDULED, 0, (3, 3))]
#[case::after_the_last_date(SCHEDULED, 60, (1, 5))]
fn new_at(#[case] yaml: &str, #[case] now: i64, #[case] want: (usize, usize)) {
    let got = at(yaml, now);
    assert_eq!((got.prepared_stages(), got.steps_applied()), want);
}

#[rstest]
#[case::a_plain_flag(PLAIN)]
#[case::a_scheduled_flag(SCHEDULED)]
fn flag(#[case] yaml: &str) {
    assert_eq!(at(yaml, 0).flag(), &parsed(yaml));
}

#[rstest]
#[case::the_same_definition(PLAIN, true)]
#[case::another_definition(SEGMENTED, false)]
fn content_hash(#[case] yaml: &str, #[case] want: bool) {
    let hash = at(PLAIN, 0).content_hash();
    assert!(hash.is_some());
    assert_eq!(at(yaml, 0).content_hash() == hash, want);
}

#[rstest]
#[case::no_segment(PLAIN, 0)]
#[case::one_segment(SEGMENTED, 1)]
fn segment_terms(#[case] yaml: &str, #[case] want: usize) {
    assert_eq!(at(yaml, 0).segment_terms().len(), want);
}

#[rstest]
#[case::no_schedule(PLAIN, 0)]
#[case::the_next_three_dates(SCHEDULED, 3)]
fn prepared_stages(#[case] yaml: &str, #[case] want: usize) {
    assert_eq!(at(yaml, 0).prepared_stages(), want);
}

#[rstest]
#[case::before_the_first_date(0, 3)]
#[case::loaded_after_two_dates(25, 5)]
fn steps_applied(#[case] now: i64, #[case] want: usize) {
    assert_eq!(at(SCHEDULED, now).steps_applied(), want);
}

#[rstest]
#[case::the_time_it_was_loaded(25, 25, true)]
#[case::a_time_before_it_was_loaded(25, 0, true)]
#[case::a_time_past_the_stages_it_holds(0, 55, false)]
fn is_prepared(#[case] loaded: i64, #[case] now: i64, #[case] want: bool) {
    assert_eq!(at(SCHEDULED, loaded).is_prepared(second(now)), want);
}

#[rstest]
#[case::the_time_it_was_loaded(0, false)]
#[case::past_the_stages_it_holds(55, true)]
fn is_behind(#[case] now: i64, #[case] want: bool) {
    assert_eq!(at(SCHEDULED, 0).is_behind(second(now)), want);
}

#[rstest]
#[case::nothing_to_add(0, None)]
#[case::past_the_stages_it_holds(55, Some(true))]
fn advanced(#[case] now: i64, #[case] want: Option<bool>) {
    let got = at(SCHEDULED, 0).advanced(second(now));
    assert_eq!(got.map(|flag| flag.is_prepared(second(now))), want);
}
