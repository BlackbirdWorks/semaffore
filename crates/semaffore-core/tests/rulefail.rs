//! A rule that cannot be evaluated is counted every time and told within the budget of five lines each second, for all
//! flag sets and loads together (semaphore `flagdef/failure_log.go`).

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_core::{
    Child, Elapsed, FlagSetState, MAX_FLAG_SERIES, Registry, RuleFailureLog, Snapshot,
    evaluate_many_in, evaluate_one_in,
};
use semaffore_eval::{
    Clock, Context, PreparedFlag, Queries, Reason, RuleCost, RuleFailure, RuleKind,
};
use semaffore_testhelpers::capture_logs;

struct Fixed;
impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

const DIRECT_RULES: &str = r#"
f:
  variations: {on: true, off: false}
  targeting:
    - query: '{"%":[1]}'
      variation: off
    - query: '{"==":[1,1]}'
      variation: on
  defaultRule: {variation: off}
"#;

/// The failing rule is only in a scheduled step, due before the [`Fixed`] clock.
const STEP_RULES: &str = r#"
f:
  variations: {on: true, off: false}
  defaultRule: {variation: off}
  scheduledRollout:
    - date: 1969-01-01T00:00:00Z
      targeting:
        - query: '{"%":[1]}'
          variation: off
"#;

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
                    .map(|(key, flag)| (key, Arc::new(PreparedFlag::new(flag, &queries)).into()))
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
        assert_eq!(
            failures.counter().load(Ordering::Relaxed),
            want_count,
            "{}",
            case.name
        );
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
    assert_eq!(
        failures.counter().load(Ordering::Relaxed),
        2,
        "every failure counts"
    );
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
    // length of the lists, failures counted after the request
    for (length, want) in [(3, 0), (1_000, 1), (3, 1)] {
        let got = evaluate_one_in(&set, "f", &with(length), &Fixed, &mut Child::default())
            .await
            .unwrap();
        assert_eq!(
            (got.variation.as_ref(), got.reason),
            ("off", Reason::Default),
            "{length}"
        );
        assert_eq!(failures.counter().load(Ordering::Relaxed), want, "{length}");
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

#[test]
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
async fn numbers_of(rules: &[String]) -> semaffore_core::RuleStats {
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

#[tokio::test]
async fn the_rules_of_all_flags_share_one_budget() {
    let log = capture_logs();
    let failures = relay_log(&Arc::default());
    let yaml = r#"
a:
  variations: {on: true, off: false}
  targeting:
    - {query: '{"%":[1]}', variation: off}
    - {query: '{"%":[2]}', variation: off}
  defaultRule: {variation: on}
b:
  variations: {on: true, off: false}
  targeting:
    - {query: '{"%":[3]}', variation: off}
  defaultRule: {variation: on}
"#;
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
    assert_eq!(
        failures.counter().load(Ordering::Relaxed),
        6,
        "every failure counts"
    );
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        5,
        "{told}"
    );
}

#[tokio::test]
async fn a_flag_list_answers_the_named_flags_that_exist_in_key_order() {
    let flag = "variations: {on: true, off: false}\n  defaultRule: {variation: on}";
    let yaml = format!("a:\n  {flag}\nb:\n  {flag}\nc:\n  {flag}\n");
    let set = load("main", &yaml, &relay_log(&Arc::default()));
    let cases: [(&str, &[&str], &[&str]); 4] = [
        ("no list", &[], &["a", "b", "c"]),
        ("unordered", &["c", "a"], &["a", "c"]),
        ("unknown names", &["d", "b", "0"], &["b"]),
        ("nothing known", &["d"], &[]),
    ];
    for (name, list, want) in cases {
        let wanted = list.iter().map(|&key| key.to_owned()).collect();
        let got: Vec<&str> =
            evaluate_many_in(&set, &wanted, &context(), &Fixed, &mut Child::default())
                .await
                .into_iter()
                .map(|(key, _)| key)
                .collect();
        assert_eq!(got, want, "{name}");
    }
}

/// A publication without a flag gives back its series once all of them are taken.
#[test]
fn a_removed_flag_gives_back_its_series() {
    let registry = Registry::new();
    let log = registry.rule_failure_log();
    let failure = [RuleFailure {
        rule_index: 0,
        limit: false,
    }];
    for gone in 0..MAX_FLAG_SERIES {
        log.note("main", &format!("gone{gone}"), &failure);
    }
    let yaml = "kept:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    registry.store(Snapshot::new(vec![load("main", yaml, &log)]));
    log.note("main", "kept", &failure);

    let counted = log.by_flag();
    assert_eq!(
        (counted.flags, counted.other),
        (vec![("main".to_owned(), "kept".to_owned(), 1)], 0)
    );
}
