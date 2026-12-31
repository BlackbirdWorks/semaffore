//! A flag with scheduled steps holds a bounded number of stages, and answers every date as the steps applied for that
//! date alone would.

#![cfg(test)]

use semaffore_testhelpers::FixedClock;
use semaffore_testhelpers::prepare_flag;
use std::fmt::Write as _;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::Flag;
use semaffore_eval::schedule::with_due_steps;
use semaffore_eval::{Context, EvalInputs, PreparedFlag, Queries, evaluate};

// Miri takes hours over 2000 steps; the crate forbids unsafe code, and 20 steps still reach a ready stage, a date
// past the ready stages and the steps applied for one request
const STEPS: usize = if cfg!(miri) { 20 } else { 2000 };
const HALF: usize = STEPS / 2;
const FIRST: i64 = 1_900_000_000;

fn second(of: i64) -> i128 {
    i128::from(of).saturating_mul(1_000_000_000)
}

fn date_of(step: usize) -> i64 {
    FIRST.saturating_add(i64::try_from(step).unwrap().saturating_mul(10))
}

/// Each step sets the version and the default variation; the first and last ones add a variation and a named rule.
fn scheduled() -> Flag {
    let mut yaml = String::from(
        "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  metadata: {owner: team}\n  scheduledRollout:\n",
    );
    for step in 0..STEPS {
        let at = Timestamp::from_second(date_of(step)).unwrap();
        let variation = if step % 2 == 0 { "b" } else { "a" };
        writeln!(
            yaml,
            "    - date: {at}\n      version: v{step}\n      defaultRule: {{variation: {variation}}}"
        )
        .unwrap();
        if step == 0 || step == STEPS - 1 {
            writeln!(
                yaml,
                "      variations: {{v{step}: {step}}}\n      targeting:\n        - {{name: r{step}, query: 'role eq \"r{step}\"', variation: v{step}}}"
            )
            .unwrap();
        }
    }
    semaffore_testhelpers::flags(&yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap()
}

fn answer(flag: &PreparedFlag, at: i128, role: &str) -> String {
    let date = Timestamp::from_nanosecond(at).unwrap();
    let ctx = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"role":"{role}","semaphore":{{"currentDateTime":"{date}"}}}}"#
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
    format!(
        "{} {:?} {} {:?} {:?} {:?}",
        got.variation,
        got.value,
        got.reason.as_str(),
        got.evaluated_rule_name(),
        got.version,
        got.metadata
    )
}

/// The reference: the steps due at `at` applied to the flag, which then has no schedule.
fn per_date(flag: &Flag, at: i128, role: &str) -> String {
    let mut stepped = with_due_steps(flag, at).unwrap_or_else(|| flag.clone());
    stepped.scheduled_rollout = None;
    let queries = Queries::for_flags([&stepped]);
    answer(&prepare_flag(stepped, &queries), at, role)
}

// `want`: the steps whose date needs no work at evaluation
#[rstest]
#[case::before_the_first_date_the_next_three(
    |flag: Flag, queries: &Queries| prepare_flag(flag, queries),
    0..3
)]
#[case::loaded_halfway_the_current_date_and_the_next_three(
    |flag: Flag, queries: &Queries| PreparedFlag::new_at(flag, queries, second(date_of(HALF))),
    HALF..HALF + 4
)]
#[case::advanced_halfway(
    |flag: Flag, queries: &Queries| {
        prepare_flag(flag, queries)
            .advanced(second(date_of(HALF)))
            .unwrap()
    },
    HALF..HALF + 4
)]
#[case::loaded_after_the_last_date_the_current_one(
    |flag: Flag, queries: &Queries| PreparedFlag::new_at(flag, queries, second(date_of(STEPS))),
    STEPS - 1..STEPS
)]
fn only_the_stages_near_the_date_are_ready(
    #[case] prepare: fn(Flag, &Queries) -> PreparedFlag,
    #[case] want: std::ops::Range<usize>,
) {
    let flag = scheduled();
    let queries = Queries::for_flags([&flag]);
    let flag = prepare(flag, &queries);
    let ready: Vec<usize> = (0..STEPS)
        .filter(|step| flag.is_prepared(second(date_of(*step))))
        .collect();
    assert_eq!(ready, want.collect::<Vec<_>>());
}

#[rstest]
fn every_date_answers_as_its_steps_applied_alone() {
    let flag = scheduled();
    let queries = Queries::for_flags([&flag]);
    let from_start = prepare_flag(flag.clone(), &queries);
    let late = PreparedFlag::new_at(flag.clone(), &queries, second(date_of(STEPS - 2)));
    let advanced = from_start.advanced(second(date_of(1))).unwrap();
    let prepared = [
        ("from the start", &from_start),
        ("loaded late", &late),
        ("advanced", &advanced),
    ];
    let last = STEPS - 1;
    let last_role = format!("r{last}");
    for step in [0, 1, 2, 3, 4, HALF, last - 1, last] {
        for offset in [-1, 0, 1] {
            let at = second(date_of(step).saturating_add(offset));
            for role in ["guest", "r0", last_role.as_str()] {
                let want = per_date(&flag, at, role);
                for (name, flag) in prepared {
                    let got = answer(flag, at, role);
                    assert_eq!(got, want, "{name}: step {step} {offset:+} {role}");
                }
            }
        }
    }
    // both paths were taken: a ready stage, and the steps applied for the request
    assert!(from_start.is_prepared(second(date_of(0))));
    assert!(!from_start.is_prepared(second(date_of(HALF))));
    assert!(late.is_prepared(second(date_of(last))));
    assert!(!late.is_prepared(second(date_of(1))));
}

/// Each step appends one unnamed rule that cannot be evaluated, so the answer names one failed rule for each time a
/// step was applied.
fn appending(steps: usize) -> Flag {
    let mut yaml = String::from(
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n",
    );
    for step in 0..steps {
        let at = Timestamp::from_second(date_of(step)).unwrap();
        writeln!(
            yaml,
            "    - date: {at}\n      targeting:\n        - {{query: '{{\"%\":[1]}}', variation: a}}"
        )
        .unwrap();
    }
    semaffore_testhelpers::flags(&yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap()
}

/// The places of the rules that an evaluation at the date of `step` told as failed.
fn failed_rules(flag: &PreparedFlag, step: usize) -> Vec<usize> {
    let at = Timestamp::from_second(date_of(step)).unwrap();
    let ctx = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"semaphore":{{"currentDateTime":"{at}"}}}}"#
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
    got.rule_failures
        .iter()
        .map(|failure| failure.rule_index)
        .collect()
}

const APPENDED: usize = 12;

// `dates`: the steps whose dates the flag is moved to, one after the other
#[rstest]
#[case::as_loaded(0, &[])]
#[case::advanced_one_date_at_a_time(0, &[1, 2, 3, 4, 5, 6])]
#[case::advanced_over_several_dates(0, &[2, 7])]
#[case::advanced_past_the_ready_ones(0, &[9])]
#[case::asked_twice_for_one_date(0, &[5, 5])]
#[case::loaded_late_then_advanced(6, &[8, APPENDED - 1])]
fn every_date_has_each_due_step_once(#[case] loaded: usize, #[case] dates: &[usize]) {
    let flag = appending(APPENDED);
    let queries = Queries::for_flags([&flag]);
    let mut flag = PreparedFlag::new_at(flag, &queries, second(date_of(loaded)));
    for &step in dates {
        if let Some(next) = flag.advanced(second(date_of(step))) {
            flag = next;
        }
    }
    // ready stages and the steps applied for one request
    for step in 0..APPENDED {
        let want: Vec<usize> = (0..=step).collect();
        assert_eq!(failed_rules(&flag, step), want, "step {step}");
    }
}

#[rstest]
#[case::before_the_step(second(1_000_000_000), "a ")]
#[case::after_the_step(second(2_000_000_000), "b ")]
fn blank_queries_and_shares_are_those_of_the_stage_of_the_date(
    #[case] at: i128,
    #[case] want: &str,
) {
    let yaml = include_str!("fixtures/schedule_stages/blank_query.yaml");
    let flag = semaffore_testhelpers::flags(yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let queries = Queries::for_flags([&flag]);
    let flag = prepare_flag(flag, &queries);
    let got = answer(&flag, at, "none");
    assert!(got.starts_with(want) && got.contains("blank"), "{got}");
}
