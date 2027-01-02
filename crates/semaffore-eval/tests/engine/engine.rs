//! Behaviour of the engine on small flags: reason, error code, cacheable.

use semaffore_testhelpers::FixedClock;
use semaffore_testhelpers::prepare_flag;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::Flag;
use semaffore_eval::{
    COSTLY_NODES, Clock, Context, ErrorCode, EvalInputs, Folds, PreparedFlag, Queries, RuleFailure,
};
use semaffore_rules::{SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus};
use serde_json::{Value, json};

fn prepared(flag: &Flag) -> PreparedFlag {
    prepare_flag(flag.clone(), &Queries::for_flags([flag]))
}

// one flag each: its name and its file
const STATIC: (&str, &str) = ("static", include_str!("../fixtures/engine/static.yaml"));
const RULED: (&str, &str) = ("ruled", include_str!("../fixtures/engine/ruled.yaml"));
const SPLIT: (&str, &str) = ("split", include_str!("../fixtures/engine/split.yaml"));
const PROGRESSIVE: (&str, &str) = (
    "progressive",
    include_str!("../fixtures/engine/progressive.yaml"),
);
const RULED_SPLIT: (&str, &str) = (
    "ruled-split",
    include_str!("../fixtures/engine/ruled-split.yaml"),
);
const NO_DEFAULT: (&str, &str) = (
    "no-default",
    include_str!("../fixtures/engine/no-default.yaml"),
);
const SCHEDULED: (&str, &str) = (
    "scheduled",
    include_str!("../fixtures/engine/scheduled.yaml"),
);
const EXPERIMENT: (&str, &str) = (
    "experiment",
    include_str!("../fixtures/engine/experiment.yaml"),
);
const OFF: (&str, &str) = ("off", include_str!("../fixtures/engine/off.yaml"));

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

/// The instant of the clock and no segments.
fn inputs() -> EvalInputs<'static> {
    EvalInputs::new(
        &FixedClock(Timestamp::UNIX_EPOCH),
        &semaffore_rules::NoSegments,
    )
}

const LATE: (&str, &str) = (
    "late",
    r"
late:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 9999-12-31T12:00:00Z
      defaultRule: {variation: b}
",
);
const EMPTY_KEY: &str = include_str!("../fixtures/engine/empty_bucketing_key.yaml");

/// A context without a targeting key.
fn keyless(plan: &str) -> Context {
    Context {
        key: String::new(),
        ..with(&json!({"plan": plan}))
    }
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
// semaphore reads an instant that `jiff::Timestamp` can not hold (the last day of the year 9999)
#[case::a_second_before_a_step_of_year_9999(LATE, dated("9999-12-31T11:59:59Z"), ("a", "STATIC", None, false))]
#[case::at_a_step_of_year_9999(LATE, dated("9999-12-31T12:00:00Z"), ("b", "STATIC", None, false))]
// semaphore `GetBucketingKeyValue` reads `bucketingKey: ""` as an unset one (`bucketing_key_audit_test.go`)
#[case::empty_bucketing_key_a_rule_matches_without_a_key(
    ("min", EMPTY_KEY),
    keyless("pro"),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
#[case::empty_bucketing_key_a_percentage_needs_a_key(
    ("min", EMPTY_KEY),
    keyless("free"),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
#[case::empty_bucketing_key_the_default_percentage_needs_a_key(
    ("min3", EMPTY_KEY),
    keyless("pro"),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
#[case::missing_custom_bucketing_key_fails_the_lookup(
    ("custom", EMPTY_KEY),
    keyless("pro"),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
#[case::unset_bucketing_key_keeps_the_missing_key_answer(
    ("unset", EMPTY_KEY),
    keyless("pro"),
    ("SdkDefault", "ERROR", Some("TARGETING_KEY_MISSING"), false)
)]
fn evaluate(#[case] flag: (&str, &str), #[case] ctx: Context, #[case] want: Answer<'_>) {
    let prepared_flag = loaded(flag).unwrap();
    let got = semaffore_eval::evaluate(&prepared_flag, flag.0, &ctx, inputs());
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

// the name of the rule is read from the answer, not held in the metadata; `want`: the name and `trackEvents`
#[rstest]
#[case::rule_name_and_metadata(RULED, "admin", (Some("admins"), true))]
#[case::no_rule_answered(STATIC, "admin", (None, true))]
fn evaluated_rule_name(
    #[case] flag: (&str, &str),
    #[case] role: &str,
    #[case] want: (Option<&str>, bool),
) {
    let prepared = loaded(flag).unwrap();
    let got = semaffore_eval::evaluate(&prepared, flag.0, &with(&json!({"role": role})), inputs());
    assert_eq!((got.evaluated_rule_name(), got.track_events), want);
    assert_eq!(got.metadata.get("evaluatedRuleName"), None);
}

/// A ramp of one microsecond, read at 10 % of it: the elapsed time and the total are cut after the subtraction, not
/// each instant on its own (that read the same ramp as 100 % done and served the end variation to every key).
#[rstest]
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
        semaffore_eval::evaluate(&flag, "sub-micro", &ctx, inputs())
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

/// Rounding in `elapsed * ((end - initial) / total)` must not serve `new` 1 ns before the end when `end` serves `old`.
#[rstest]
#[case::overshoot_at_1013(
    "ramp-edge",
    "user-169430",
    "2033-03-03T09:46:39.999999999Z",
    "2033-03-03T09:46:40Z"
)]
fn progressive_rollout_does_not_overshoot_end_percentage(
    #[case] flag_key: &str,
    #[case] key: &str,
    #[case] just_before: &str,
    #[case] at_end: &str,
) {
    let flags = semaffore_testhelpers::flags(&format!(
        r"
{flag_key}:
  variations: {{old: 1, new: 2}}
  defaultRule:
    progressiveRollout:
      initial: {{variation: old, percentage: 0, date: 2030-01-01T00:00:00Z}}
      end: {{variation: new, percentage: 1.013, date: {at_end}}}
"
    ))
    .unwrap()
    .0;
    let flag = prepared(flags.get(flag_key).unwrap());
    let served = |at: &str| {
        let ctx = Context {
            key: key.into(),
            attributes: serde_json::from_str(&format!(
                r#"{{"semaphore":{{"currentDateTime":"{at}"}}}}"#
            ))
            .unwrap(),
            ..Context::default()
        };
        semaffore_eval::evaluate(&flag, flag_key, &ctx, inputs())
            .variation
            .into_owned()
    };
    assert_eq!(served(at_end), "old");
    assert_eq!(served(just_before), "old");
}

#[rstest]
#[case::both_percentages_nan_before_the_end(".nan", ".nan", "2030-06-01T00:00:00Z")]
#[case::both_percentages_nan_at_the_end(".nan", ".nan", "2031-01-01T00:00:00Z")]
#[case::initial_percentage_nan(".nan", "50", "2030-06-01T00:00:00Z")]
#[case::end_percentage_nan_before_the_end("0", ".nan", "2030-06-01T00:00:00Z")]
fn progressive_rollout_with_nan_percentages_serves_the_initial_variation(
    #[case] initial: &str,
    #[case] end: &str,
    #[case] at: &str,
) {
    let flags = semaffore_testhelpers::flags(&format!(
        r"
f:
  variations: {{old: 1, new: 2}}
  defaultRule:
    progressiveRollout:
      initial: {{variation: old, percentage: {initial}, date: 2030-01-01T00:00:00Z}}
      end: {{variation: new, percentage: {end}, date: 2031-01-01T00:00:00Z}}
"
    ))
    .unwrap()
    .0;
    let ctx = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(
            r#"{{"semaphore":{{"currentDateTime":"{at}"}}}}"#
        ))
        .unwrap(),
        ..Context::default()
    };
    let flag = prepared(&flags["f"]);
    let got = semaffore_eval::evaluate(&flag, "f", &ctx, inputs());
    assert_eq!(got.variation.as_ref(), "old");
}

/// Rule 0 fails (the Go library panics), rule 1 needs more work than the limit allows, rule 2 matches.
fn failing_rules() -> String {
    let big = vec!["0"; 400].join(",");
    include_str!("../fixtures/engine_01.txt").replace("@big@", &big)
}

/// Rule 0 fails; rule 1 matches but its progressive rollout ends before it starts (no variation can be chosen).
const BROKEN_RAMP: &str = include_str!("../fixtures/engine/broken_ramp.yaml");

// `failures`: the index of each failed rule and whether a limit stopped it
#[rstest]
#[case::a_rule_that_cannot_be_evaluated_is_named_by_place_only(
    failing_rules(),
    Context::default(),
    ("on", None),
    &[(0, false), (1, true)]
)]
#[case::a_flag_config_error_keeps_the_rules_that_failed_before_it(
    BROKEN_RAMP.to_owned(),
    with(&json!({})),
    ("SdkDefault", Some("FLAG_CONFIG")),
    &[(0, false)]
)]
fn evaluate_names_the_rules_that_failed(
    #[case] yaml: String,
    #[case] ctx: Context,
    #[case] want: (&str, Option<&str>),
    #[case] failures: &[(usize, bool)],
) {
    let flags = semaffore_testhelpers::flags(&yaml).unwrap().0;
    let flag = prepared(&flags["f"]);
    let got = semaffore_eval::evaluate(&flag, "f", &ctx, inputs());
    let error = got.error_code.map(ErrorCode::as_str);
    assert_eq!((got.variation.as_ref(), error), want);
    let failed: Vec<RuleFailure> = failures
        .iter()
        .map(|&(rule_index, limit)| RuleFailure { rule_index, limit })
        .collect();
    assert_eq!(got.rule_failures, failed);
}

/// One copy of the flag's metadata serves every rule: a copy for each named rule grew as rules times metadata.
#[rstest]
fn every_rule_answers_with_the_one_copy_of_the_metadata() {
    let yaml = include_str!("../fixtures/engine/shared_metadata.yaml");
    let flags = semaffore_testhelpers::flags(yaml).unwrap().0;
    let flag = prepared(&flags["f"]);
    let as_role = |role: &str| Context {
        key: "u1".into(),
        attributes: serde_json::from_str(&format!(r#"{{"role":"{role}"}}"#)).unwrap(),
        ..Context::default()
    };
    let answer =
        |role: &str| semaffore_eval::evaluate(&flag, "f", &as_role(role), inputs()).metadata;
    let unnamed = answer("guest");
    assert!(std::ptr::eq(answer("admin"), unnamed), "admin");
    assert!(std::ptr::eq(answer("staff"), unnamed), "staff");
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
fn evaluate_reads_the_clock_only_for_a_flag_that_depends_on_the_date(
    #[case] flag: (&str, &str),
    #[case] want: usize,
) {
    let clock = Counted::default();
    let inputs = EvalInputs::new(&clock, &semaffore_rules::NoSegments);
    let _ = semaffore_eval::evaluate(
        &loaded(flag).unwrap(),
        flag.0,
        &with(&json!({"role": "tester"})),
        inputs,
    );
    assert_eq!(clock.0.load(Ordering::Relaxed), want);
}

/// The cost of the rules that ran is told also when the flag then ends in a configuration error.
#[rstest]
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
    let outcome = semaffore_eval::evaluate(&flag, "broken", &context, inputs());
    assert_eq!(outcome.error_code, Some(ErrorCode::FlagConfig));
    let cost = outcome.costly_rule.unwrap();
    assert_eq!(cost.rule_index, 0);
    assert!(cost.nodes >= COSTLY_NODES, "{}", cost.nodes);
}

#[rstest]
#[case::flags_that_share_their_folds_answer_as_each_alone(
    include_str!("../fixtures/engine/shared_folds.yaml"),
    &["on", "on"],
    // three comparisons of `team` without regard to case, in two flags: one copy in lower case
    r#"Folds([("RED", "red")])"#
)]
fn evaluate_folding(#[case] file: &str, #[case] want: &[&str], #[case] held: &str) {
    let flags = semaffore_testhelpers::flags(file).unwrap().0;
    let context = Context {
        key: "u1".into(),
        attributes: serde_json::from_str(r#"{"team":"RED"}"#).unwrap(),
        ..Context::default()
    };
    let inputs = inputs();
    let mut folds = Folds::default();
    let got: Vec<String> = flags
        .iter()
        .map(|(key, flag)| {
            let flag = prepared(flag);
            semaffore_eval::evaluate_folding(&flag, key, &context, inputs, &mut folds)
                .variation
                .into_owned()
        })
        .collect();
    assert_eq!(got, want);
    // the cache has no accessor: its `Debug` form is what it holds
    assert_eq!(format!("{folds:?}"), held);
}

fn layered(request: &str, enrichment: &str) -> Context {
    Context {
        key: "u1".to_owned(),
        attributes: serde_json::from_str(request).unwrap_or_default(),
        enrichment: Arc::new(serde_json::from_str(enrichment).unwrap_or_default()),
        ..Context::default()
    }
}

/// `bob` is the one member of every segment.
struct Bob;

impl SegmentLookup for Bob {
    fn answer(&self, _segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        let state = if subject.and_then(Value::as_str) == Some("bob") {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        };
        SegmentAnswer {
            state,
            status: SegmentStatus::None,
        }
    }
}

// one flag each: its name and its file
const QUERY: (&str, &str) = ("query", include_str!("../fixtures/enrichment/query.yaml"));
const LOGIC: (&str, &str) = ("logic", include_str!("../fixtures/enrichment/logic.yaml"));
const SEGMENT: (&str, &str) = (
    "segment",
    include_str!("../fixtures/enrichment/segment.yaml"),
);
const DATED: (&str, &str) = ("dated", include_str!("../fixtures/enrichment/dated.yaml"));
const TEAM_SPLIT: (&str, &str) = (
    "split",
    r"
split:
  bucketingKey: team
  variations: {on: true, off: false}
  defaultRule: {percentage: {on: 100, off: 0}}
",
);
const REQUEST: &str = r#"{"user":"al","plan":"free","org":{"tier":"tin"},"semaphore":{"currentDateTime":"2020-01-01T00:00:00Z"}}"#;
const SPLIT_REQUEST: &str = r#"{"team":""}"#;
const ENRICHMENT: &str = r#"{"user":"bob","plan":"paid","org":{"tier":"gold"},"semaphore":{"currentDateTime":"2026-01-01T00:00:00Z"}}"#;

#[rstest]
#[case::query_without_enrichment(QUERY, REQUEST, "{}", "off")]
#[case::query_with_enrichment(QUERY, REQUEST, ENRICHMENT, "on")]
#[case::logic_without_enrichment(LOGIC, REQUEST, "{}", "off")]
#[case::logic_with_enrichment(LOGIC, REQUEST, ENRICHMENT, "on")]
#[case::segment_without_enrichment(SEGMENT, REQUEST, "{}", "off")]
#[case::segment_with_enrichment(SEGMENT, REQUEST, ENRICHMENT, "on")]
#[case::dated_without_enrichment(DATED, REQUEST, "{}", "SdkDefault")]
#[case::dated_with_enrichment(DATED, REQUEST, ENRICHMENT, "on")]
// the attribute a flag's `bucketingKey` names; the request's one is empty, which a flag that splits users cannot use
#[case::the_bucketing_key_of_the_request(TEAM_SPLIT, SPLIT_REQUEST, "{}", "SdkDefault")]
#[case::the_bucketing_key_in_the_enrichment(TEAM_SPLIT, SPLIT_REQUEST, r#"{"team":"a"}"#, "on")]
fn evaluate_reads_the_enrichment_over_the_request(
    #[case] flag: (&str, &str),
    #[case] request: &str,
    #[case] layer: &str,
    #[case] want: &str,
) {
    let (name, yaml) = flag;
    let flags = semaffore_testhelpers::flags(yaml).unwrap().0;
    let flag = prepare_flag(flags[name].clone(), &Queries::for_flags(flags.values()));
    let outcome = semaffore_eval::evaluate(
        &flag,
        name,
        &layered(request, layer),
        EvalInputs::new(&FixedClock(Timestamp::UNIX_EPOCH), &Bob),
    );
    assert_eq!(outcome.variation, want);
}
