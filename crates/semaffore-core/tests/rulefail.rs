//! A rule that cannot be evaluated is counted every time and told within the budget of five lines each second, for all
//! flag sets and loads together (semaphore `flagdef/failure_log.go`).

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::evaluate_many_in;
use semaffore_testhelpers::evaluate_one_in;
use semaffore_testhelpers::prepare_flag;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::{
    Child, Elapsed, FlagSetState, MAX_FLAG_SERIES, Registry, RuleFailureLog, RuleStats,
};
use semaffore_eval::{Clock, Context, Queries, Reason, RuleCost, RuleFailure, RuleKind};
use semaffore_testhelpers::capture_logs;

struct Fixed;
impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

const DIRECT_RULES: &str = include_str!("fixtures/rulefail_direct_rules.yaml");

/// The failing rule is only in a scheduled step, due before the [`Fixed`] clock.
const STEP_RULES: &str = include_str!("fixtures/rulefail_step_rules.yaml");

/// The clock of the budget, moved by the test.
#[derive(Default)]
struct Millis(AtomicU64);
impl Elapsed for Millis {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::Relaxed))
    }
}

/// The log of a relay, over a clock the test holds.
fn relay_log(clock: &Arc<Millis>) -> Arc<RuleFailureLog> {
    let clock = Arc::clone(clock);
    Arc::new(RuleFailureLog::default().with_clock(clock))
}

/// One load of a flag set, telling into the log of the relay.
fn load(name: &str, yaml: &str, failures: &Arc<RuleFailureLog>) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(yaml).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let flags: BTreeMap<_, _> = flags.into_iter().collect();
    FlagSetState::shared(
        name.to_owned(),
        Vec::new(),
        (
            Arc::new(
                flags
                    .into_iter()
                    .map(|(key, flag)| (key, Arc::new(prepare_flag(flag, &queries)).into()))
                    .collect(),
            ),
            Arc::new(queries),
        ),
        "1".to_owned(),
        Arc::clone(failures),
    )
}

fn context() -> Context {
    Context {
        key: "a-user-key".into(),
        ..Context::default()
    }
}

#[rstest]
#[tokio::test]
async fn failing_evaluations_are_counted_and_told_within_the_budget_of_each_second() {
    struct Case {
        name: &'static str,
        at: u64,
        flag_set: &'static str,
        evaluations: usize,
        /// Lines this step adds, the failures counted after it and the `suppressed` of its first line.
        want: (usize, u64, Option<u64>),
    }
    // the steps of one relay: two flag sets name one flag file, each load of a set is a new state
    let cases = [
        Case {
            name: "the first five of a second are told",
            at: 0,
            flag_set: "a",
            evaluations: 20,
            want: (5, 20, None),
        },
        Case {
            name: "another flag set of the same file has no budget of its own",
            at: 500,
            flag_set: "b",
            evaluations: 20,
            want: (0, 40, None),
        },
        Case {
            name: "the next second says how many were left out",
            at: 1_000,
            flag_set: "b",
            evaluations: 3,
            want: (3, 43, Some(35)),
        },
        Case {
            name: "a loaded set is told again each time, none left out",
            at: 4_000,
            flag_set: "a",
            evaluations: 3,
            want: (3, 46, None),
        },
    ];
    let log = capture_logs();
    let clock = Arc::new(Millis::default());
    let failures = relay_log(&clock);
    for case in cases {
        clock.0.store(case.at, Ordering::Relaxed);
        let set = load(case.flag_set, DIRECT_RULES, &failures);
        let before = log.text().len();
        for _ in 0..case.evaluations {
            let got = evaluate_one_in(&set, "f", &context(), &Fixed, &mut Child::default())
                .await
                .unwrap();
            assert_eq!(got.variation, "on", "{}", case.name);
        }
        let told = log.text().split_off(before);
        let lines: Vec<&str> = told
            .lines()
            .filter(|line| line.contains("error while evaluating the jsonlogic query"))
            .collect();
        let (want_lines, want_count, want_suppressed) = case.want;
        assert_eq!(lines.len(), want_lines, "{}: {told}", case.name);
        assert_eq!(failures.stats().failures, want_count, "{}", case.name);
        assert_eq!(
            told.matches("suppressed=").count(),
            usize::from(want_suppressed.is_some()),
            "{}: {told}",
            case.name
        );
        if let Some(left) = want_suppressed {
            assert!(
                lines[0].contains(&format!("suppressed={left}")),
                "{}: {told}",
                case.name
            );
        }
        for line in &lines {
            assert!(
                line.contains("rule_index=0")
                    && line.contains(r#"flag="f""#)
                    && line.contains(&format!(r#"flag_set="{}""#, case.flag_set)),
                "{}: {line}",
                case.name
            );
        }
        assert!(
            !told.contains("a-user-key") && !told.contains(r#""%""#),
            "{}: no context or document in the line: {told}",
            case.name
        );
    }
}

#[rstest]
#[tokio::test]
async fn a_failing_rule_of_a_scheduled_step_is_told() {
    let log = capture_logs();
    let failures = relay_log(&Arc::default());
    let set = load("main", STEP_RULES, &failures);
    for _ in 0..2 {
        evaluate_one_in(&set, "f", &context(), &Fixed, &mut Child::default())
            .await
            .unwrap();
    }
    assert_eq!(failures.stats().failures, 2, "every failure counts");
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        2,
        "{told}"
    );
}

/// A rule that a request drives over its budget: the flag falls to its next rule or its default, the relay answers the next
/// request, and the failure is counted and told as a limit.
#[rstest]
#[tokio::test]
async fn a_rule_over_its_budget_leaves_the_flag_to_its_default() {
    const RULES: &str = r#"
f:
  variations: {on: true, off: false}
  targeting:
    - query: '{"some":[{"var":"v"},{"some":[{"var":"w"},{"==":[{"var":""},"x"]}]}]}'
      variation: on
  defaultRule: {variation: off}
"#;
    let log = capture_logs();
    let failures = relay_log(&Arc::default());
    let set = load("main", RULES, &failures);
    let with = |length: usize| Context {
        attributes: [
            ("v".to_owned(), vec!["x"; length].into()),
            ("w".to_owned(), vec!["y"; length].into()),
        ]
        .into_iter()
        .collect(),
        ..context()
    };
    // the step, the length of the lists, failures counted after the request
    for (step, length, want) in [
        ("a short list is within the budget", 3, 0),
        ("a long list is over it", 1_000, 1),
        ("a short list again counts nothing more", 3, 1),
    ] {
        let got = evaluate_one_in(&set, "f", &with(length), &Fixed, &mut Child::default())
            .await
            .unwrap();
        assert_eq!(
            (got.variation.as_ref(), got.reason),
            ("off", Reason::Default),
            "{step}"
        );
        assert_eq!(failures.stats().failures, want, "{step}");
    }
    let told = log.text();
    assert_eq!(
        told.matches("needs more work or memory than the limit allows")
            .count(),
        1,
        "{told}"
    );
    // the numbers an operator reads: the failure, that it was a limit, and what the costly rule took
    let stats = failures.stats();
    assert_eq!((stats.failures, stats.over_budget), (1, 1));
    assert!(
        stats.most_steps >= u64::try_from(semaffore_eval::COSTLY_STEPS).unwrap()
            && stats.most_nodes > 0,
        "{stats:?}"
    );
    assert!(told.contains(r#"kind="jsonlogic""#), "{told}");
    assert!(told.contains("costly rule"), "{told}");
}

fn cost(rule_index: usize, steps: usize, nodes: usize) -> RuleCost {
    RuleCost {
        rule_index,
        kind: RuleKind::JsonLogic,
        steps,
        nodes,
        most_nodes: nodes,
    }
}

#[rstest]
fn a_costly_rule_is_told_at_most_once_in_a_second() {
    let log = capture_logs();
    let clock = Arc::new(Millis::default());
    let failures = relay_log(&clock);
    // the time of an evaluation, and the lines told after it
    for (at, want) in [(0, 1), (999, 1), (1_000, 2), (1_500, 2), (3_000, 3)] {
        clock.0.store(at, Ordering::Relaxed);
        failures.note_cost("main", "f", Some(cost(0, 20_000, 1)));
        assert_eq!(log.text().matches("costly rule").count(), want, "at {at}");
    }
}

/// The numbers kept from one evaluation of a flag whose rules are given.
async fn numbers_of(rules: &[String]) -> RuleStats {
    let failures = relay_log(&Arc::default());
    let targeting = rules.iter().fold(String::new(), |lines, rule| {
        lines + "    - {query: '" + rule + "', variation: off}\n"
    });
    let yaml = format!(
        "f:\n  variations: {{on: true, off: false}}\n  targeting:\n{targeting}  defaultRule: {{variation: on}}\n"
    );
    let set = load("main", &yaml, &failures);
    let context = Context {
        attributes: [
            ("v".to_owned(), vec!["x"; 30_000].into()),
            (
                "obj".to_owned(),
                serde_json::json!({"list": vec![1; 1 << 20]}),
            ),
        ]
        .into_iter()
        .collect(),
        ..context()
    };
    let got = evaluate_one_in(&set, "f", &context, &Fixed, &mut Child::default()).await;
    assert!(got.is_some());
    failures.stats()
}

#[rstest]
#[tokio::test]
async fn the_numbers_of_every_costly_rule_are_kept() {
    let _log = capture_logs();
    // a rule that takes many steps and has few nodes, and one that has many nodes and takes few steps
    let steps = r#"{"in":["y",{"var":"v"}]}"#.to_owned();
    let nodes = format!(r#"{{"and":[false{}]}}"#, ",1".repeat(1_500));
    let output = r#"{"set":[{"var":"obj"},"k",1]}"#.to_owned();

    let alone = numbers_of(std::slice::from_ref(&nodes)).await;
    assert!(
        alone.most_nodes >= 1_500,
        "costly by its nodes only: {alone:?}"
    );
    assert!(
        alone.most_steps < u64::try_from(semaffore_eval::COSTLY_STEPS).unwrap(),
        "{alone:?}"
    );

    let both = numbers_of(&[steps, nodes]).await;
    assert!(both.most_nodes >= 1_500, "{both:?}");
    assert!(both.most_steps >= 30_000, "{both:?}");

    let large = numbers_of(&[output]).await;
    assert_eq!((large.failures, large.over_budget), (1, 1), "{large:?}");
}

#[rstest]
#[tokio::test]
async fn the_rules_of_all_flags_share_one_budget() {
    let log = capture_logs();
    let failures = relay_log(&Arc::default());
    let yaml = include_str!("fixtures/rulefail_flags.yaml");
    let set = load("main", yaml, &failures);
    for _ in 0..2 {
        evaluate_many_in(
            &set,
            &std::collections::BTreeSet::new(),
            &context(),
            &Fixed,
            &mut Child::default(),
        )
        .await;
    }
    assert_eq!(failures.stats().failures, 6, "every failure counts");
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        5,
        "{told}"
    );
}

#[rstest]
#[case::no_list(&[], &["a", "b", "c"])]
#[case::unordered(&["c", "a"], &["a", "c"])]
#[case::unknown_names(&["d", "b", "0"], &["b"])]
#[case::nothing_known(&["d"], &[])]
#[tokio::test]
async fn a_flag_list_answers_the_named_flags_that_exist_in_key_order(
    #[case] list: &[&str],
    #[case] want: &[&str],
) {
    let flag = "variations: {on: true, off: false}\n  defaultRule: {variation: on}";
    let yaml = format!("a:\n  {flag}\nb:\n  {flag}\nc:\n  {flag}\n");
    let set = load("main", &yaml, &relay_log(&Arc::default()));
    let wanted = list.iter().map(|&key| key.to_owned()).collect();
    let got: Vec<&str> = evaluate_many_in(&set, &wanted, &context(), &Fixed, &mut Child::default())
        .await
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(got, want);
}

/// A publication without a flag gives back its series once all of them are taken.
#[rstest]
fn a_removed_flag_gives_back_its_series() {
    let registry = Registry::default();
    let log = registry.rule_failure_log();
    let failure = [RuleFailure {
        rule_index: 0,
        limit: false,
    }];
    for gone in 0..MAX_FLAG_SERIES {
        log.note("main", &format!("gone{gone}"), &failure);
    }
    let yaml = "kept:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    registry.store(snapshot_of(vec![load("main", yaml, &log)]));
    log.note("main", "kept", &failure);

    let counted = log.by_flag();
    assert_eq!(
        (counted.flags, counted.other),
        (vec![("main".to_owned(), "kept".to_owned(), 1)], 0)
    );
}

const FAILURE: RuleFailure = RuleFailure {
    rule_index: 0,
    limit: false,
};

const LIMIT: RuleFailure = RuleFailure {
    rule_index: 1,
    limit: true,
};

#[rstest]
#[case::the_counter_given_is_the_one_counted_on(7, 8)]
#[case::from_zero(0, 1)]
fn new(#[case] held: u64, #[case] want: u64) {
    let counter = Arc::new(AtomicU64::new(held));
    let failures = RuleFailureLog::new(Arc::clone(&counter));
    failures.note("main", "f", &[FAILURE]);
    assert_eq!(counter.load(Ordering::Relaxed), want);
}

#[rstest]
#[case::a_clock_that_stands_keeps_one_second(0, 5)]
#[case::a_clock_that_moves_gives_a_new_budget(1_000, 10)]
fn with_clock(#[case] then: u64, #[case] want: usize) {
    let log = capture_logs();
    let clock = Arc::new(Millis::default());
    let failures = relay_log(&clock);
    failures.note("main", "f", &[FAILURE; 6]);
    clock.0.store(then, Ordering::Relaxed);
    failures.note("main", "f", &[FAILURE; 6]);
    let told = log.text();
    assert_eq!(told.matches("error while evaluating").count(), want);
}

#[rstest]
#[case::none(&[], &[], 0)]
#[case::in_order_of_set_and_flag(&[("b", "f"), ("a", "g"), ("a", "g")], &[("a", "g", 2), ("b", "f", 1)], 0)]
fn by_flag(#[case] noted: &[(&str, &str)], #[case] want: &[(&str, &str, u64)], #[case] other: u64) {
    let failures = RuleFailureLog::default();
    for (set, flag) in noted {
        failures.note(set, flag, &[FAILURE]);
    }
    let counted = failures.by_flag();
    let flags: Vec<(&str, &str, u64)> = counted
        .flags
        .iter()
        .map(|(set, flag, count)| (set.as_str(), flag.as_str(), *count))
        .collect();
    assert_eq!((flags.as_slice(), counted.other), (want, other));
}

#[rstest]
#[case::no_failure(&[], 0, 0, "error while evaluating", 0)]
#[case::a_failure(&[FAILURE], 1, 0, "error while evaluating", 1)]
#[case::one_over_a_limit(&[LIMIT], 1, 1, "than the limit allows", 1)]
fn note(
    #[case] noted: &[RuleFailure],
    #[case] failed: u64,
    #[case] over_budget: u64,
    #[case] line: &str,
    #[case] lines: usize,
) {
    let log = capture_logs();
    let failures = RuleFailureLog::default();
    failures.note("main", "f", noted);
    let stats = failures.stats();
    assert_eq!((stats.failures, stats.over_budget), (failed, over_budget));
    assert_eq!(log.text().matches(line).count(), lines);
}

#[rstest]
#[case::no_cost(None, 0, 0)]
#[case::a_cost_is_told(Some(cost(0, 20_000, 3)), 20_000, 1)]
fn note_cost(#[case] noted: Option<RuleCost>, #[case] steps: u64, #[case] lines: usize) {
    let log = capture_logs();
    let failures = RuleFailureLog::default();
    failures.note_cost("main", "f", noted);
    assert_eq!(failures.stats().most_steps, steps);
    assert_eq!(log.text().matches("costly rule").count(), lines);
}

#[rstest]
#[case::nothing_yet(&[], RuleStats::default())]
#[case::the_most_of_each_is_kept(
    &[cost(0, 10, 9), cost(0, 30, 2)],
    RuleStats { failures: 0, over_budget: 0, most_steps: 30, most_nodes: 9 }
)]
fn stats(#[case] costs: &[RuleCost], #[case] want: RuleStats) {
    let failures = RuleFailureLog::default();
    for &noted in costs {
        failures.note_cost("main", "f", Some(noted));
    }
    assert_eq!(failures.stats(), want);
}
