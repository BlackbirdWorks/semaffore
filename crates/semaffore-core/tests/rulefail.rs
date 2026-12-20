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

struct Fixed;
impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// One load of a flag set: a new state, so a new log with nothing told, the counter shared.
fn load(counter: &Arc<AtomicU64>) -> FlagSetState {
    let flags = Flags::from_yaml(
        r#"
f:
  variations: {on: true, off: false}
  targeting:
    - query: '{"%":[1]}'
      variation: off
    - query: '{"==":[1,1]}'
      variation: on
  defaultRule: {variation: off}
"#,
    )
    .unwrap()
    .0;
    let queries = Queries::for_flags(flags.values());
    let flags: BTreeMap<_, _> = flags.into_iter().collect();
    let failures = Arc::new(RuleFailureLog::new(&flags, Arc::clone(counter)));
    FlagSetState {
        name: "main".to_owned(),
        api_keys: Vec::new(),
        flags,
        queries,
        version: "1".to_owned(),
        terms: BTreeMap::new(),
        segments: None,
        flag_segments: BTreeMap::new(),
        failures,
    }
}

#[tokio::test]
async fn failing_evaluations_are_counted_and_told_once_until_a_reload() {
    let log = Log::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish(),
    );
    let counter = Arc::new(AtomicU64::new(0));
    let ctx = Context {
        key: "a-user-key".into(),
        ..Context::default()
    };
    let set = load(&counter);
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
    let set = load(&counter);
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
