//! Golden parity: every line of `golden/eval.jsonl` was produced by semaphore's engine (`tools/golden`); the Rust engine
//! must give the same answer in every field.

use std::collections::BTreeMap;

use jiff::Timestamp;
use semaffore_eval::{Clock, Context, EvalInputs, Outcome, PreparedFlag, Queries, evaluate};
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

/// How many rows to read, or `None` for all of them. Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
fn sample() -> Option<usize> {
    let set = std::env::var("SEMAFFORE_SAMPLE")
        .ok()
        .and_then(|rows| rows.parse().ok());
    set.or_else(|| cfg!(miri).then_some(300))
        .filter(|rows| *rows > 0)
}

/// Every row, or a sample spread over the whole corpus (the rows are grouped by flag or by case).
fn rows() -> Vec<&'static str> {
    sample().map_or_else(
        || EVALS.lines().collect(),
        |rows| semaffore_testhelpers::spread_lines(EVALS, rows),
    )
}

/// The line number of a context is its id.
fn read_context(lines: &[&str], id: u64) -> Option<(String, Map<String, Value>)> {
    let line = lines.get(usize::try_from(id).ok()?)?;
    let v: Value = serde_json::from_str(line).ok()?;
    (v.get("id").and_then(Value::as_u64) == Some(id)).then_some(())?;
    let attrs = v
        .get("attrs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    Some((text(&v, "key"), attrs))
}

/// The metadata as the answer writes it: the flag's own and the name of the rule that answered.
#[cfg(test)]
fn written_metadata(got: &Outcome<'_>) -> Value {
    let mut metadata = got.metadata.clone();
    if let Some(name) = got.evaluated_rule_name() {
        metadata.insert("evaluatedRuleName".into(), Value::String(name.to_owned()));
    }
    if metadata.is_empty() {
        Value::Null
    } else {
        Value::Object(metadata)
    }
}

#[test]
fn golden_agrees_with_semaphore() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let inputs = EvalInputs::new(&Fixed, &NO);
    // the line number of a context is its id; a context is read when a row asks for it, so a sample parses few
    let context_lines: Vec<&str> = CONTEXTS.lines().collect();
    let mut contexts: BTreeMap<u64, (String, Map<String, Value>)> = BTreeMap::new();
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
    for line in rows() {
        total += 1;
        let want: Value = serde_json::from_str(line).unwrap();
        let name = text(&want, "flag");
        let id = want["ctx"].as_u64().unwrap();
        let (key, attrs) = contexts
            .entry(id)
            .or_insert_with(|| read_context(&context_lines, id).unwrap());
        let mut attributes = attrs.clone();
        let mut sem = Map::new();
        sem.insert("currentDateTime".into(), want["time"].clone());
        attributes.insert("semaphore".into(), Value::Object(sem));
        let ctx = Context {
            key: key.clone(),
            anonymous: attrs.get("anonymous") == Some(&Value::Bool(true)),
            attributes,
            ..Context::default()
        };
        let flag = PreparedFlag::new(flags[&name].clone(), &queries);
        let got = evaluate(&flag, &name, &ctx, inputs);
        let want_metadata = want.get("metadata").cloned().unwrap_or(Value::Null);
        let want_rule = want_metadata
            .get("evaluatedRuleName")
            .cloned()
            .unwrap_or(Value::Null);
        let got_rule = got.evaluated_rule_name();
        let got_meta = written_metadata(&got);
        let row: [(&str, bool); 9] = [
            ("variation", got.variation == text(&want, "variation")),
            (
                "value",
                same_json(
                    got.value.as_deref().unwrap_or(&Value::Null),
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
                got.version.as_deref().unwrap_or_default() == text(&want, "version"),
            ),
            ("ruleName", serde_json::json!(got_rule) == want_rule),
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
