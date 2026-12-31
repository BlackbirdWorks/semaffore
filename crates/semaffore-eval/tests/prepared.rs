//! `PreparedFlag`: one table for each public method.

#![cfg(test)]

use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::Flag;
use semaffore_eval::{Context, EvalInputs, PreparedFlag, Queries, evaluate};
use semaffore_testhelpers::FixedClock;

/// A flag with a step at each of the seconds 10, 20, 30, 40 and 50; each sets a version and appends one rule that
/// cannot be evaluated, so an answer names one failed rule for each time a step was applied.
const SCHEDULED: &str = include_str!("fixtures/prepared/scheduled.yaml");
const PLAIN: &str = "f: {variations: {a: 1}, defaultRule: {variation: a}}";
const SEGMENTED: &str = "f: {variations: {a: 1}, targeting: [{query: 'k in segment(\"x\")', variation: a}], \
    defaultRule: {variation: a}}";

/// The dates of the steps of `SCHEDULED`.
const DATES: [i64; 5] = [10, 20, 30, 40, 50];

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

fn ready_dates(flag: &PreparedFlag) -> Vec<i64> {
    DATES
        .into_iter()
        .filter(|date| flag.is_prepared(second(*date)))
        .collect()
}

/// The version and the places of the failed rules that the flag answers with at `date`.
fn answer(flag: &PreparedFlag, date: i64) -> (Option<String>, Vec<usize>) {
    let date = Timestamp::from_second(date).unwrap();
    let ctx = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"semaphore":{{"currentDateTime":"{date}"}}}}"#
        ))
        .unwrap(),
        ..Context::default()
    };
    let got = evaluate(
        flag,
        "f",
        &ctx,
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    let failed = got.rule_failures.iter().map(|failure| failure.rule_index);
    (got.version.as_deref().map(str::to_owned), failed.collect())
}

/// Before the first date and at each date, a flag with `steps` scheduled steps answers with every due step applied
/// once.
fn assert_each_due_step_once(flag: &PreparedFlag, steps: usize) {
    for (due, date) in std::iter::once(0).chain(DATES).enumerate() {
        let due = due.min(steps);
        let version = (due > 0).then(|| format!("v{due}"));
        let want = (version, (0..due).collect::<Vec<_>>());
        assert_eq!(answer(flag, date), want, "date {date}");
    }
}

// `ready`: the dates whose stage is held; `steps`: the scheduled steps of the flag
#[rstest]
#[case::no_schedule(PLAIN, 0, &DATES, 0)]
#[case::before_the_first_date(SCHEDULED, 0, &[10, 20, 30], 5)]
#[case::after_the_last_date(SCHEDULED, 60, &[50], 5)]
fn new_at(#[case] yaml: &str, #[case] now: i64, #[case] ready: &[i64], #[case] steps: usize) {
    let got = at(yaml, now);
    assert_eq!(ready_dates(&got), ready);
    assert_each_due_step_once(&got, steps);
}

// a flag without a schedule has its one form ready for every date
#[rstest]
#[case::no_schedule(PLAIN, &DATES)]
#[case::the_next_three_dates(SCHEDULED, &[10, 20, 30])]
fn stages_held(#[case] yaml: &str, #[case] want: &[i64]) {
    assert_eq!(ready_dates(&at(yaml, 0)), want);
}

// the dates the flag has no stage for apply their steps for the evaluation
#[rstest]
#[case::before_the_first_date(0)]
#[case::loaded_after_two_dates(25)]
fn steps_applied(#[case] now: i64) {
    assert_each_due_step_once(&at(SCHEDULED, now), DATES.len());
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
