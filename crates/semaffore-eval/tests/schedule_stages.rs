//! A flag with scheduled steps holds a bounded number of stages, and answers every date as the steps applied for that
//! date alone would.

#![cfg(test)]

use std::fmt::Write as _;

use jiff::Timestamp;
use semaffore_config::Flag;
use semaffore_eval::schedule::with_due_steps;
use semaffore_eval::{Clock, Context, EvalInputs, PreparedFlag, Queries, evaluate};

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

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
        EvalInputs::new(&Fixed, &semaffore_rules::NoSegments),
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
    answer(&PreparedFlag::new(stepped, &queries), at, role)
}

#[test]
fn stages_are_bounded_and_each_step_is_applied_once() {
    struct Case {
        name: &'static str,
        flag: PreparedFlag,
        /// Stages held and steps applied to build them.
        want: (usize, usize),
    }
    let flag = scheduled();
    let queries = Queries::for_flags([&flag]);
    let from_start = PreparedFlag::new(flag.clone(), &queries);
    let halfway = second(date_of(HALF));
    let advanced = from_start.advanced(halfway).unwrap();
    let cases = [
        Case {
            name: "before the first date: the next three",
            flag: from_start,
            want: (3, 3),
        },
        Case {
            name: "loaded halfway: the current date and the next three",
            flag: PreparedFlag::new_at(flag.clone(), &queries, halfway),
            want: (4, HALF + 4),
        },
        Case {
            name: "advanced halfway: the steps already applied are not applied again",
            flag: advanced,
            want: (4, HALF + 4),
        },
        Case {
            name: "loaded after the last date: the current one",
            flag: PreparedFlag::new_at(flag, &queries, second(date_of(STEPS))),
            want: (1, STEPS),
        },
    ];
    for case in cases {
        let got = (case.flag.prepared_stages(), case.flag.steps_applied());
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn every_date_answers_as_its_steps_applied_alone() {
    let flag = scheduled();
    let queries = Queries::for_flags([&flag]);
    let from_start = PreparedFlag::new(flag.clone(), &queries);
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

#[test]
fn blank_queries_and_shares_are_those_of_the_stage_of_the_date() {
    let yaml = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {name: blank, query: '  ', percentage: {a: 100, b: 0}}\n  defaultRule: {percentage: {a: 100}}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      targeting:\n        - {name: blank, percentage: {a: 0, b: 100}}\n";
    let flag = semaffore_testhelpers::flags(yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let queries = Queries::for_flags([&flag]);
    let flag = PreparedFlag::new(flag, &queries);
    for (name, at, want) in [
        ("before the step", second(1_000_000_000), "a"),
        ("after the step", second(2_000_000_000), "b"),
    ] {
        let got = answer(&flag, at, "none");
        assert!(
            got.starts_with(&format!("{want} ")) && got.contains("blank"),
            "{name}: {got}"
        );
    }
}
