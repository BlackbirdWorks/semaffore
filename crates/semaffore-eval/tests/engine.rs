//! Behaviour of the engine on small flags: reason, error code, cacheable.

use semaffore_testhelpers::FixedClock;
use std::sync::atomic::{AtomicUsize, Ordering};

use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::Flag;
use semaffore_eval::{
    COSTLY_NODES, Clock, Context, ErrorCode, EvalInputs, Folds, PreparedFlag, Queries, RuleFailure,
    evaluate, evaluate_folding,
};
use serde_json::{Value, json};

fn prepared(flag: &Flag) -> PreparedFlag {
    PreparedFlag::new(flag.clone(), &Queries::for_flags([flag]))
}

// one flag each: its name and its file
const STATIC: (&str, &str) = ("static", include_str!("fixtures/engine/static.yaml"));
const RULED: (&str, &str) = ("ruled", include_str!("fixtures/engine/ruled.yaml"));
const SPLIT: (&str, &str) = ("split", include_str!("fixtures/engine/split.yaml"));
const PROGRESSIVE: (&str, &str) = (
    "progressive",
    include_str!("fixtures/engine/progressive.yaml"),
);
const RULED_SPLIT: (&str, &str) = (
    "ruled-split",
    include_str!("fixtures/engine/ruled-split.yaml"),
);
const NO_DEFAULT: (&str, &str) = (
    "no-default",
    include_str!("fixtures/engine/no-default.yaml"),
);
const SCHEDULED: (&str, &str) = ("scheduled", include_str!("fixtures/engine/scheduled.yaml"));
const EXPERIMENT: (&str, &str) = (
    "experiment",
    include_str!("fixtures/engine/experiment.yaml"),
);
const OFF: (&str, &str) = ("off", include_str!("fixtures/engine/off.yaml"));

fn loaded(flag: (&str, &str)) -> Option<PreparedFlag> {
    let flags = semaffore_testhelpers::flags(flag.1).ok()?.0;
    flags.get(flag.0).map(prepared)
}

fn with(attributes: &Value) -> Context {
    Context {
        key: "u1".into(),
        attributes: attributes.as_object().cloned().unwrap_or_default(),
        ..Context::default()
    }
}

fn dated(text: &str) -> Context {
    with(&json!({"semaphore": {"currentDateTime": text}}))
}

const BEFORE: &str = "2024-12-01T00:00:00Z";
const AFTER: &str = "2025-06-01T00:00:00Z";

/// What an evaluation answers: variation, reason, error code, cacheable.
type Answer<'a> = (&'a str, &'a str, Option<&'a str>, bool);

#[rstest]
#[case::static_flag(STATIC, with(&json!({})), ("on", "STATIC", None, true))]
#[case::a_rule_matches(RULED, with(&json!({"role": "admin"})), ("on", "TARGETING_MATCH", None, true))]
#[case::no_rule_matches(RULED, with(&json!({})), ("off", "DEFAULT", None, true))]
#[case::disabled(OFF, with(&json!({})), ("SdkDefault", "DISABLED", None, true))]
#[case::a_split(SPLIT, with(&json!({})), ("b", "SPLIT", None, true))]
#[case::a_split_of_a_rule(RULED_SPLIT, with(&json!({"role": "admin"})), ("b", "TARGETING_MATCH_SPLIT", None, true))]
#[case::a_ramp_of_a_rule(PROGRESSIVE, with(&json!({"role": "tester"})), ("old", "TARGETING_MATCH_SPLIT", None, false))]
#[case::a_ramp_not_reached(PROGRESSIVE, with(&json!({})), ("old", "DEFAULT", None, true))]
#[case::before_a_scheduled_step(SCHEDULED, dated(BEFORE), ("a", "STATIC", None, false))]
#[case::after_a_scheduled_step(SCHEDULED, dated(AFTER), ("b", "STATIC", None, false))]
#[case::before_the_experiment(EXPERIMENT, dated(BEFORE), ("SdkDefault", "DISABLED", None, false))]
#[case::no_default_rule(NO_DEFAULT, with(&json!({})), ("SdkDefault", "ERROR", Some("FLAG_CONFIG"), false))]
#[case::a_split_without_a_key(
    SPLIT,
    Context::default(),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
fn reasons(#[case] flag: (&str, &str), #[case] ctx: Context, #[case] want: Answer<'_>) {
    let prepared_flag = loaded(flag).unwrap();
    let got = evaluate(
        &prepared_flag,
        flag.0,
        &ctx,
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(
        (
            got.variation.as_ref(),
            got.reason.as_str(),
            got.error_code.map(ErrorCode::as_str),
            got.cacheable
        ),
        want
    );
}

#[test]
fn rule_name_and_metadata() {
    let ruled = loaded(RULED).unwrap();
    let got = evaluate(
        &ruled,
        "ruled",
        &with(&json!({"role": "admin"})),
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(got.evaluated_rule_name(), Some("admins"));
    assert!(!got.metadata.contains_key("evaluatedRuleName"));
    assert!(got.track_events);
}

/// A ramp of one microsecond, read at 10 % of it: the elapsed time and the total are cut after the subtraction, not
/// each instant on its own (that read the same ramp as 100 % done and served the end variation to every key).
#[test]
fn progressive_rollout_keeps_the_nanoseconds() {
    let flags = semaffore_testhelpers::flags(
        r"
sub-micro:
  variations: {old: 1, new: 2}
  defaultRule:
    progressiveRollout:
      initial: {variation: old, percentage: 0, date: 2030-01-01T00:00:00.000000900Z}
      end: {variation: new, percentage: 100, date: 2030-01-01T00:00:00.000001900Z}
",
    )
    .unwrap()
    .0;
    let flag = prepared(flags.get("sub-micro").unwrap());
    let served = |key: &str, at: &str| {
        let ctx = Context {
            key: key.into(),
            attributes: serde_json::from_str(&format!(
                r#"{{"semaphore":{{"currentDateTime":"{at}"}}}}"#
            ))
            .unwrap(),
            ..Context::default()
        };
        evaluate(
            &flag,
            "sub-micro",
            &ctx,
            EvalInputs::new(
                &FixedClock(Timestamp::UNIX_EPOCH),
                &semaffore_rules::NoSegments,
            ),
        )
        .variation
        .into_owned()
    };
    let keys: Vec<String> = (0..1000).map(|i| format!("user-{i}")).collect();
    let new_at = |at: &str| keys.iter().filter(|k| served(k, at) == "new").count();
    let tenth = new_at("2030-01-01T00:00:00.000001000Z");
    assert!((50..=200).contains(&tenth), "about 10 % of 1000: {tenth}");
    assert_eq!(new_at("2030-01-01T00:00:00.000000800Z"), 0);
    assert_eq!(new_at("2030-01-01T00:00:00.000001900Z"), keys.len());
}

/// An instant that `jiff::Timestamp` can not hold, but semaphore reads (the last day of the year 9999), moves the
/// clock; the same text of a ramp date is read too.
#[rstest]
#[case::a_second_before("9999-12-31T11:59:59Z", "a")]
#[case::at_the_step("9999-12-31T12:00:00Z", "b")]
fn dates_at_the_end_of_year_9999_are_kept(#[case] text: &str, #[case] want: &str) {
    let flags = semaffore_testhelpers::flags(
        r"
late:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 9999-12-31T12:00:00Z
      defaultRule: {variation: b}
",
    )
    .unwrap()
    .0;
    let flag = prepared(flags.get("late").unwrap());
    let got = evaluate(
        &flag,
        "late",
        &dated(text),
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(got.variation, want);
}

#[test]
fn a_rule_that_cannot_be_evaluated_is_named_by_place_only() {
    // rule 0 fails (the Go library panics), rule 1 needs more work than the limit allows, rule 2 matches
    let big = vec!["0"; 400].join(",");
    let text = format!(
        r#"
f:
  variations: {{on: true, off: false}}
  targeting:
    - query: '{{"%":[1]}}'
      variation: off
    - query: '{{"contains_all":[[{big}],[{big}]]}}'
      variation: off
    - query: '{{"==":[1,1]}}'
      variation: on
  defaultRule: {{variation: off}}
"#
    );
    let flags = semaffore_testhelpers::flags(&text).unwrap().0;
    let flag = prepared(flags.get("f").unwrap());
    let got = evaluate(
        &flag,
        "f",
        &Context::default(),
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(got.variation, "on");
    assert_eq!(
        got.rule_failures,
        vec![
            RuleFailure {
                rule_index: 0,
                limit: false
            },
            RuleFailure {
                rule_index: 1,
                limit: true
            }
        ]
    );
}

#[test]
fn a_flag_config_error_keeps_the_rules_that_failed_before_it() {
    // rule 0 fails; rule 1 matches but its progressive rollout ends before it starts (no variation can be chosen)
    let flags = semaffore_testhelpers::flags(
        r#"
f:
  variations: {on: true, off: false}
  targeting:
    - name: broken
      query: '{"%":[1]}'
      variation: off
    - name: ramp
      progressiveRollout:
        initial: {variation: off, percentage: 0, date: 2025-02-01T00:00:00Z}
        end: {variation: on, percentage: 100, date: 2025-01-01T00:00:00Z}
  defaultRule: {variation: off}
"#,
    )
    .unwrap()
    .0;
    let flag = prepared(flags.get("f").unwrap());
    let ctx = Context {
        key: "u1".into(),
        ..Context::default()
    };
    let got = evaluate(
        &flag,
        "f",
        &ctx,
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(got.error_code.map(ErrorCode::as_str), Some("FLAG_CONFIG"));
    assert_eq!(
        got.rule_failures,
        vec![RuleFailure {
            rule_index: 0,
            limit: false
        }]
    );
}

// semaphore `GetBucketingKeyValue` returns the targeting key for `bucketingKey: ""` without the emptiness check
#[rstest]
#[case::rule_matches_without_a_key("min", "pro", ("a", "TARGETING_MATCH", None))]
#[case::percentage_needs_a_key("min", "free", ("SdkDefault", "ERROR", Some("FLAG_CONFIG")))]
#[case::default_percentage_needs_a_key("min3", "pro", ("SdkDefault", "ERROR", Some("FLAG_CONFIG")))]
#[case::unset_bucketing_key_keeps_the_missing_key_answer(
    "unset",
    "pro",
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"))
)]
fn an_explicit_empty_bucketing_key_uses_the_targeting_key_even_when_it_is_empty(
    #[case] name: &str,
    #[case] plan: &str,
    #[case] want: (&str, &str, Option<&str>),
) {
    let flags =
        semaffore_testhelpers::flags(include_str!("fixtures/engine/empty_bucketing_key.yaml"))
            .unwrap()
            .0;
    let ctx = Context {
        attributes: serde_json::from_str(&format!(r#"{{"plan":"{plan}"}}"#)).unwrap(),
        ..Context::default()
    };
    let flag = prepared(&flags[name]);
    let got = evaluate(
        &flag,
        name,
        &ctx,
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(
        (
            got.variation.as_ref(),
            got.reason.as_str(),
            got.error_code.map(ErrorCode::as_str)
        ),
        want
    );
}

/// One copy of the flag's metadata serves every rule: a copy for each named rule grew as rules times metadata.
#[rstest]
#[case::the_first_rule("admin")]
#[case::the_second_rule("staff")]
fn every_rule_answers_with_the_one_copy_of_the_metadata(#[case] role: &str) {
    let yaml = r#"
f:
  variations: {on: true, off: false}
  targeting:
    - {name: admins, query: 'role eq "admin"', variation: on}
    - {name: staff, query: 'role eq "staff"', variation: on}
  defaultRule: {variation: off}
  metadata: {owner: team}
"#;
    let flags = semaffore_testhelpers::flags(yaml).unwrap().0;
    let flag = prepared(&flags["f"]);
    let as_role = |role: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(r#"{{"role":"{role}"}}"#)).unwrap(),
        ..Context::default()
    };
    let answer = |role: &str| {
        let inputs = EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        );
        evaluate(&flag, "f", &as_role(role), inputs).metadata
    };
    let unnamed = answer("guest");
    assert!(std::ptr::eq(answer(role), unnamed));
}

/// A clock that counts how often it is read.
#[derive(Default)]
struct Counted(AtomicUsize);

impl Clock for Counted {
    fn now(&self) -> Timestamp {
        self.0.fetch_add(1, Ordering::Relaxed);
        Timestamp::UNIX_EPOCH
    }
}

/// As semaphore does (`internal_flag.go`): the date is read once for each flag that depends on it, so there is no one
/// instant for a whole answer, and a flag with no date to compare reads no clock.
#[rstest]
#[case::static_flag(STATIC, 0)]
#[case::ruled(RULED, 0)]
#[case::split(SPLIT, 0)]
#[case::off(OFF, 0)]
#[case::progressive(PROGRESSIVE, 1)]
#[case::scheduled(SCHEDULED, 1)]
#[case::experiment(EXPERIMENT, 1)]
fn only_a_flag_that_depends_on_the_date_reads_the_clock(
    #[case] flag: (&str, &str),
    #[case] want: usize,
) {
    let clock = Counted::default();
    let inputs = EvalInputs::new(&clock, &semaffore_rules::NoSegments);
    let _ = evaluate(
        &loaded(flag).unwrap(),
        flag.0,
        &with(&json!({"role": "tester"})),
        inputs,
    );
    assert_eq!(clock.0.load(Ordering::Relaxed), want);
}

/// The cost of the rules that ran is told also when the flag then ends in a configuration error.
#[test]
fn a_configuration_error_keeps_the_cost_of_the_rules_that_ran() {
    let terms = vec!["false"; COSTLY_NODES].join(",");
    let text = format!(
        "broken:\n  variations: {{a: 1}}\n  targeting:\n    - query: '{{\"or\":[{terms}]}}'\n      variation: a\n  \
         defaultRule: {{}}\n"
    );
    let flags = semaffore_testhelpers::flags(&text).unwrap().0;
    let flag = prepared(&flags["broken"]);
    let context = Context {
        key: "u1".into(),
        ..Context::default()
    };
    let outcome = evaluate(
        &flag,
        "broken",
        &context,
        EvalInputs::new(
            &FixedClock(Timestamp::UNIX_EPOCH),
            &semaffore_rules::NoSegments,
        ),
    );
    assert_eq!(outcome.error_code, Some(ErrorCode::FlagConfig));
    let cost = outcome.costly_rule.unwrap();
    assert_eq!(cost.rule_index, 0);
    assert!(cost.nodes >= COSTLY_NODES, "{}", cost.nodes);
}

#[test]
fn flags_that_share_their_folds_answer_as_each_alone() {
    let flags = semaffore_testhelpers::flags(
        r#"
one:
  variations: {on: true, off: false}
  targeting:
    - {query: 'team eq "blue"', variation: on}
    - {query: 'team sw "re"', variation: on}
  defaultRule: {variation: off}
two:
  variations: {on: true, off: false}
  targeting:
    - {query: 'team co "ed"', variation: on}
  defaultRule: {variation: off}
"#,
    )
    .unwrap()
    .0;
    let context = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(r#"{"team":"RED"}"#).unwrap(),
        ..Context::default()
    };
    let inputs = EvalInputs::new(
        &FixedClock(Timestamp::UNIX_EPOCH),
        &semaffore_rules::NoSegments,
    );
    let mut folds = Folds::default();
    let got: Vec<String> = flags
        .iter()
        .map(|(key, flag)| {
            let flag = prepared(flag);
            evaluate_folding(&flag, key, &context, inputs, &mut folds)
                .variation
                .into_owned()
        })
        .collect();
    assert_eq!(got, ["on", "on"]);
}
