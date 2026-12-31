//! Golden parity: every line of `semaffore-testhelpers/fixtures/golden/eval/eval.jsonl` was produced by semaphore's engine (`tools/golden`); the Rust engine
//! must give the same answer in every field.

use semaffore_testhelpers::FixedClock;
use semaffore_testhelpers::prepare_flag;
use semaffore_testhelpers::same_json;
use std::collections::BTreeMap;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_eval::{Context, EvalInputs, Outcome, Queries, evaluate};
use serde_json::{Map, Value};

fn text(line: &Value, field: &str) -> String {
    line.get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

const NO: semaffore_rules::NoSegments = semaffore_rules::NoSegments;

/// Every row, or a sample spread over the whole corpus (the rows are grouped by flag or by case).
fn rows(evals: &str) -> Vec<&str> {
    semaffore_testhelpers::corpus_sample().map_or_else(
        || evals.lines().collect(),
        |rows| semaffore_testhelpers::spread_lines(evals, rows),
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
    let mut metadata: Map<String, Value> = got
        .metadata
        .iter()
        .map(|(name, value)| (name.to_owned(), value.clone()))
        .collect();
    if let Some(name) = got.evaluated_rule_name() {
        metadata.insert("evaluatedRuleName".into(), Value::String(name.to_owned()));
    }
    if metadata.is_empty() {
        Value::Null
    } else {
        Value::Object(metadata)
    }
}

#[rstest]
#[case::golden(
    semaffore_testhelpers::fixtures::golden_eval_flags(),
    semaffore_testhelpers::fixtures::golden_eval_contexts(),
    semaffore_testhelpers::fixtures::golden_eval_rows()
)]
fn golden_agrees_with_semaphore(
    #[case] flags_yaml: &str,
    #[case] contexts_jsonl: &str,
    #[case] evals_jsonl: &str,
) {
    let flags = semaffore_testhelpers::flags(flags_yaml).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let inputs = EvalInputs::new(&FixedClock(Timestamp::UNIX_EPOCH), &NO);
    // the line number of a context is its id; a context is read when a row asks for it, so a sample parses few
    let context_lines: Vec<&str> = contexts_jsonl.lines().collect();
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
    for line in rows(evals_jsonl) {
        total = total.saturating_add(1);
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
        let flag = prepare_flag(flags[&name].clone(), &queries);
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
                let entry = bad.entry(field).or_default();
                *entry = entry.saturating_add(1);
                if samples.len() < 12 {
                    samples.push(format!("{field}: {line}\n   got {got:?}"));
                }
            }
        }
    }
    assert!(
        total > 0 && (semaffore_testhelpers::corpus_sample().is_some() || total > 20_000),
        "golden file too small or no row compared: {total}"
    );
    assert_eq!(fields.len(), 9);
    assert!(
        bad.is_empty(),
        "{total} lines, mismatches {bad:?}\n{}",
        samples.join("\n")
    );
}
