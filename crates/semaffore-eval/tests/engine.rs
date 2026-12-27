//! Behaviour of the engine on small flags: reason, error code, cacheable.

use semaffore_testhelpers::FixedClock;
use std::sync::atomic::{AtomicUsize, Ordering};

use jiff::Timestamp;
use semaffore_config::Flag;
use semaffore_eval::{
    COSTLY_NODES, Clock, Context, ErrorCode, EvalInputs, Folds, PreparedFlag, Queries, RuleFailure,
    evaluate, evaluate_folding,
};

fn prepared(flag: &Flag) -> PreparedFlag {
    PreparedFlag::new(flag.clone(), &Queries::for_flags([flag]))
}

const FLAGS: &str = r#"
static:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
ruled:
  variations: {on: true, off: false}
  targeting:
    - name: admins
      query: role eq "admin"
      variation: on
  defaultRule: {variation: off}
split:
  variations: {a: 1, b: 2}
  defaultRule: {percentage: {a: 50, b: 50}}
progressive:
  variations: {old: 1, new: 2}
  targeting:
    - name: ramp
      query: role eq "tester"
      progressiveRollout:
        initial: {variation: old, percentage: 0, date: 2025-01-01T00:00:00Z}
        end: {variation: new, percentage: 100, date: 2025-02-01T00:00:00Z}
  defaultRule: {variation: old}
ruled-split:
  variations: {a: 1, b: 2}
  targeting:
    - name: split-rule
      query: role eq "admin"
      percentage: {a: 50, b: 50}
  defaultRule: {variation: b}
no-default:
  variations: {a: 1}
scheduled:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2025-01-01T00:00:00Z
      defaultRule: {variation: b}
experiment:
  variations: {a: 1}
  experimentation: {start: 2030-01-01T00:00:00Z}
  defaultRule: {variation: a}
off:
  disable: true
  variations: {on: true}
  defaultRule: {variation: on}
"#;

#[test]
fn reasons() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let with = |attrs: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(attrs).unwrap(),
        ..Context::default()
    };
    let admin = with(r#"{"role":"admin"}"#);
    let tester = with(r#"{"role":"tester"}"#);
    let plain = with("{}");
    let empty = Context::default();
    let dated = |text: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"semaphore":{{"currentDateTime":"{text}"}}}}"#
        ))
        .unwrap(),
        ..Context::default()
    };
    let before = dated("2024-12-01T00:00:00Z");
    let after = dated("2025-06-01T00:00:00Z");
    // (flag, context, variation, reason, error code, cacheable)
    let rows = [
        ("static", &plain, "on", "STATIC", None, true),
        ("ruled", &admin, "on", "TARGETING_MATCH", None, true),
        ("ruled", &plain, "off", "DEFAULT", None, true),
        ("off", &plain, "SdkDefault", "DISABLED", None, true),
        ("split", &plain, "b", "SPLIT", None, true),
        (
            "ruled-split",
            &admin,
            "b",
            "TARGETING_MATCH_SPLIT",
            None,
            true,
        ),
        (
            "progressive",
            &tester,
            "old",
            "TARGETING_MATCH_SPLIT",
            None,
            false,
        ),
        ("progressive", &plain, "old", "DEFAULT", None, true),
        ("scheduled", &before, "a", "STATIC", None, false),
        ("scheduled", &after, "b", "STATIC", None, false),
        ("experiment", &before, "SdkDefault", "DISABLED", None, false),
        (
            "no-default",
            &plain,
            "SdkDefault",
            "ERROR",
            Some("FLAG_CONFIG"),
            false,
        ),
        (
            "split",
            &empty,
            "SdkDefault",
            "ERROR",
            Some("TARGETING_KEY_MISSING"),
            false,
        ),
    ];
    for (name, ctx, want_variation, want_reason, want_code, want_cacheable) in rows {
        let flag = prepared(flags.get(name).unwrap());
        let got = evaluate(
            &flag,
            name,
            ctx,
            EvalInputs::new(
                &FixedClock(Timestamp::UNIX_EPOCH),
                &semaffore_rules::NoSegments,
            ),
        );
        let label = format!("{name} {ctx:?}");
        assert_eq!(got.variation, want_variation, "{label}");
        assert_eq!(got.reason.as_str(), want_reason, "{label}");
        assert_eq!(got.error_code.map(ErrorCode::as_str), want_code, "{label}");
        assert_eq!(got.cacheable, want_cacheable, "{label}");
    }
}

#[test]
fn rule_name_and_metadata() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let admin = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(r#"{"role":"admin"}"#).unwrap(),
        ..Context::default()
    };
    let ruled = prepared(flags.get("ruled").unwrap());
    let got = evaluate(
        &ruled,
        "ruled",
        &admin,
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
#[test]
fn dates_at_the_end_of_year_9999_are_kept() {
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
    let at = |text: &str| {
        let ctx = Context {
            key: "u1".into(),
            attributes: serde_json::from_str(&format!(
                r#"{{"semaphore":{{"currentDateTime":"{text}"}}}}"#
            ))
            .unwrap(),
            ..Context::default()
        };
        evaluate(
            &flag,
            "late",
            &ctx,
            EvalInputs::new(
                &FixedClock(Timestamp::UNIX_EPOCH),
                &semaffore_rules::NoSegments,
            ),
        )
        .variation
        .into_owned()
    };
    assert_eq!(at("9999-12-31T11:59:59Z"), "a");
    assert_eq!(at("9999-12-31T12:00:00Z"), "b");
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

#[test]
fn an_explicit_empty_bucketing_key_uses_the_targeting_key_even_when_it_is_empty() {
    struct Case {
        name: &'static str,
        flag: &'static str,
        plan: &'static str,
        want_variation: &'static str,
        want_reason: &'static str,
        want_code: Option<&'static str>,
    }
    // semaphore `GetBucketingKeyValue` returns the targeting key for `bucketingKey: ""` without the emptiness check
    let text = r#"
min:
  variations: {a: a, b: b}
  bucketingKey: ""
  targeting:
    - query: 'plan eq "pro"'
      variation: a
  defaultRule: {percentage: {a: 50, b: 50}}
min3:
  variations: {a: a, b: b}
  bucketingKey: ""
  defaultRule: {percentage: {a: 50, b: 50}}
unset:
  variations: {a: a, b: b}
  defaultRule: {percentage: {a: 50, b: 50}}
"#;
    let cases = [
        Case {
            name: "rule matches without a key",
            flag: "min",
            plan: "pro",
            want_variation: "a",
            want_reason: "TARGETING_MATCH",
            want_code: None,
        },
        Case {
            name: "percentage needs a key",
            flag: "min",
            plan: "free",
            want_variation: "SdkDefault",
            want_reason: "ERROR",
            want_code: Some("FLAG_CONFIG"),
        },
        Case {
            name: "default percentage needs a key",
            flag: "min3",
            plan: "pro",
            want_variation: "SdkDefault",
            want_reason: "ERROR",
            want_code: Some("FLAG_CONFIG"),
        },
        Case {
            name: "unset bucketing key keeps the missing key answer",
            flag: "unset",
            plan: "pro",
            want_variation: "SdkDefault",
            want_reason: "ERROR",
            want_code: Some("TARGETING_KEY_MISSING"),
        },
    ];
    let flags = semaffore_testhelpers::flags(text).unwrap().0;
    for case in cases {
        let ctx = Context {
            attributes: serde_json::from_str(&format!(r#"{{"plan":"{}"}}"#, case.plan)).unwrap(),
            ..Context::default()
        };
        let flag = prepared(flags.get(case.flag).unwrap());
        let got = evaluate(
            &flag,
            case.flag,
            &ctx,
            EvalInputs::new(
                &FixedClock(Timestamp::UNIX_EPOCH),
                &semaffore_rules::NoSegments,
            ),
        );
        assert_eq!(got.variation, case.want_variation, "{}", case.name);
        assert_eq!(got.reason.as_str(), case.want_reason, "{}", case.name);
        assert_eq!(
            got.error_code.map(ErrorCode::as_str),
            case.want_code,
            "{}",
            case.name
        );
    }
}

/// One copy of the flag's metadata serves every rule: a copy for each named rule grew as rules times metadata.
#[test]
fn every_rule_answers_with_the_one_copy_of_the_metadata() {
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
    for role in ["admin", "staff"] {
        assert!(std::ptr::eq(answer(role), unnamed), "{role}");
    }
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
#[test]
fn only_a_flag_that_depends_on_the_date_reads_the_clock() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let tester = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(r#"{"role":"tester"}"#).unwrap(),
        ..Context::default()
    };
    let cases = [
        ("static", 0),
        ("ruled", 0),
        ("split", 0),
        ("off", 0),
        ("progressive", 1),
        ("scheduled", 1),
        ("experiment", 1),
    ];
    for (name, want) in cases {
        let flag = prepared(flags.get(name).unwrap());
        let clock = Counted::default();
        let inputs = EvalInputs::new(&clock, &semaffore_rules::NoSegments);
        let _ = evaluate(&flag, name, &tester, inputs);
        assert_eq!(clock.0.load(Ordering::Relaxed), want, "{name}");
    }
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
