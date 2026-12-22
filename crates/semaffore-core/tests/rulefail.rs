//! A rule that cannot be evaluated is counted every time and told once for each flag and rule until the flag set is
//! loaded again.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jiff::Timestamp;
use semaffore_config::Flags;
use semaffore_core::evaluation::{evaluate_many, evaluate_one};
use semaffore_core::rulefail::RuleFailureLog;
use semaffore_core::state::FlagSetState;
use semaffore_eval::{Clock, Context, Queries};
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

/// One load of a flag set: a new state, so a new log with nothing told, the counter shared.
fn load(yaml: &str, counter: &Arc<AtomicU64>) -> FlagSetState {
    let flags = Flags::from_yaml(yaml).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let flags: BTreeMap<_, _> = flags.into_iter().collect();
    let failures = Arc::new(RuleFailureLog::new(&flags, Arc::clone(counter)));
    FlagSetState {
        name: "main".to_owned(),
        api_keys: Vec::new(),
        flags: Arc::new(
            flags
                .into_iter()
                .map(|(key, flag)| (key, Arc::new(flag)))
                .collect(),
        ),
        rejected: 0,
        queries: Arc::new(queries),
        version: "1".to_owned(),
        terms: Arc::default(),
        segments: None,
        flag_segments: BTreeMap::new(),
        failures,
        record: None,
    }
}

#[tokio::test]
async fn failing_evaluations_are_counted_and_told_once_until_a_reload() {
    let log = capture_logs();
    let counter = Arc::new(AtomicU64::new(0));
    let ctx = Context {
        key: "a-user-key".into(),
        ..Context::default()
    };
    let set = load(DIRECT_RULES, &counter);
    for _ in 0..3 {
        let got = evaluate_one(&set, "f", &ctx, &Fixed).await.unwrap();
        assert_eq!(got.variation, "on");
    }
    let all = evaluate_many(&set, &std::collections::BTreeSet::new(), &ctx, &Fixed).await;
    assert_eq!(all.len(), 1);
    assert_eq!(counter.load(Ordering::Relaxed), 4, "every failure counts");
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        1,
        "{told}"
    );
    assert!(
        told.contains("rule_index=0")
            && told.contains(r#"flag="f""#)
            && told.contains(r#"flag_set="main""#),
        "{told}"
    );
    assert!(
        !told.contains("a-user-key") && !told.contains(r#""%""#),
        "no context or document in the line: {told}"
    );

    // a load builds a new state: told again, the counter keeps counting
    let set = load(DIRECT_RULES, &counter);
    evaluate_one(&set, "f", &ctx, &Fixed).await.unwrap();
    evaluate_one(&set, "f", &ctx, &Fixed).await.unwrap();
    assert_eq!(counter.load(Ordering::Relaxed), 6);
    assert_eq!(
        log.text()
            .matches("error while evaluating the jsonlogic query")
            .count(),
        2
    );
}

#[tokio::test]
async fn a_failing_rule_of_a_scheduled_step_is_told_once() {
    let log = capture_logs();
    let counter = Arc::new(AtomicU64::new(0));
    let ctx = Context {
        key: "a-user-key".into(),
        ..Context::default()
    };
    let set = load(STEP_RULES, &counter);
    for _ in 0..2 {
        evaluate_one(&set, "f", &ctx, &Fixed).await.unwrap();
    }
    assert_eq!(counter.load(Ordering::Relaxed), 2, "every failure counts");
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        1,
        "{told}"
    );
}

#[tokio::test]
async fn each_rule_of_each_flag_is_told_on_its_own() {
    let log = capture_logs();
    let counter = Arc::new(AtomicU64::new(0));
    let ctx = Context {
        key: "a-user-key".into(),
        ..Context::default()
    };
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
    let set = load(yaml, &counter);
    for _ in 0..2 {
        evaluate_many(&set, &std::collections::BTreeSet::new(), &ctx, &Fixed).await;
    }
    assert_eq!(counter.load(Ordering::Relaxed), 6, "every failure counts");
    let told = log.text();
    assert_eq!(
        told.matches("error while evaluating the jsonlogic query")
            .count(),
        3,
        "{told}"
    );
}
