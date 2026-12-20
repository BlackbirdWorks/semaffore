//! Golden parity: every line of `golden/eval.jsonl` was produced by semaphore's engine (`tools/golden`); the Rust engine
//! must give the same answer in every field.

use std::collections::BTreeMap;

use jiff::Timestamp;
use semaffore_config::Flags;
use semaffore_eval::{Clock, Context, Queries, evaluate};
use serde_json::{Map, Value};

struct Fixed;
impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

const FLAGS: &str = include_str!("golden/flags.yaml");
const CONTEXTS: &str = include_str!("golden/contexts.jsonl");
const EVALS: &str = include_str!("golden/eval.jsonl");

fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(i), Some(j)) = (x.as_i64(), y.as_i64()) {
                i == j
            } else if let (Some(i), Some(j)) = (x.as_u64(), y.as_u64()) {
                i == j
            } else {
                x.as_f64() == y.as_f64()
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w)))
        }
        _ => a == b,
    }
}

fn text(line: &Value, field: &str) -> String {
    line.get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

const NO: semaffore_rules::NoSegments = semaffore_rules::NoSegments;

/// Rows to read; the nightly Miri job sets `SEMAFFORE_SAMPLE` to a bound, every other run reads all of them. Zero is
/// no bound.
fn sample() -> Option<usize> {
    std::env::var("SEMAFFORE_SAMPLE")
        .ok()?
        .parse()
        .ok()
        .filter(|rows| *rows > 0)
}

#[test]
fn golden_agrees_with_semaphore() {
    let flags = Flags::from_yaml(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let mut contexts: BTreeMap<u64, (String, Map<String, Value>)> = BTreeMap::new();
    for line in CONTEXTS.lines() {
        let v: Value = serde_json::from_str(line).unwrap();
        let attrs = v["attrs"].as_object().cloned().unwrap_or_default();
        contexts.insert(v["id"].as_u64().unwrap(), (text(&v, "key"), attrs));
    }
    let fields = [
        "variation",
        "value",
        "reason",
        "errorCode",
        "cacheable",
        "trackEvents",
        "version",
        "ruleName",
        "metadata",
    ];
    let mut bad: BTreeMap<&str, usize> = BTreeMap::new();
    let mut samples: Vec<String> = Vec::new();
    let mut total = 0_usize;
    for line in EVALS.lines().take(sample().unwrap_or(usize::MAX)) {
        total += 1;
        let want: Value = serde_json::from_str(line).unwrap();
        let name = text(&want, "flag");
        let (key, attrs) = &contexts[&want["ctx"].as_u64().unwrap()];
        let mut attributes = attrs.clone();
        let mut sem = Map::new();
        sem.insert("currentDateTime".into(), want["time"].clone());
        attributes.insert("semaphore".into(), Value::Object(sem));
        let ctx = Context {
            key: key.clone(),
            anonymous: attrs.get("anonymous") == Some(&Value::Bool(true)),
            attributes,
        };
        let got = evaluate(&flags[&name], &name, &ctx, &Fixed, &queries, &NO);
        let want_metadata = want.get("metadata").cloned().unwrap_or(Value::Null);
        let want_rule = want_metadata
            .get("evaluatedRuleName")
            .cloned()
            .unwrap_or(Value::Null);
        let got_rule = got.rule_name.clone().filter(|n| !n.is_empty());
        let got_meta = if got.metadata.is_empty() {
            Value::Null
        } else {
            Value::Object(got.metadata.clone())
        };
        let row: [(&str, bool); 9] = [
            ("variation", got.variation == text(&want, "variation")),
            (
                "value",
                same_json(
                    got.value.as_ref().unwrap_or(&Value::Null),
                    want.get("value").unwrap_or(&Value::Null),
                ),
            ),
            ("reason", got.reason.as_str() == text(&want, "reason")),
            (
                "errorCode",
                got.error_code.map_or("", semaffore_eval::ErrorCode::as_str)
                    == text(&want, "errorCode"),
            ),
            (
                "cacheable",
                Some(got.cacheable) == want["cacheable"].as_bool(),
            ),
            (
                "trackEvents",
                Some(got.track_events) == want["trackEvents"].as_bool(),
            ),
            (
                "version",
                got.version.clone().unwrap_or_default() == text(&want, "version"),
            ),
            (
                "ruleName",
                got_rule.map_or(Value::Null, Value::String) == want_rule,
            ),
            ("metadata", same_json(&got_meta, &want_metadata)),
        ];
        for (field, ok) in row {
            if !ok {
                *bad.entry(field).or_default() += 1;
                if samples.len() < 12 {
                    samples.push(format!("{field}: {line}\n   got {got:?}"));
                }
            }
        }
    }
    assert!(
        total > 0 && (sample().is_some() || total > 20_000),
        "golden file too small or no row compared: {total}"
    );
    assert_eq!(fields.len(), 9);
    assert!(
        bad.is_empty(),
        "{total} lines, mismatches {bad:?}\n{}",
        samples.join("\n")
    );
}
