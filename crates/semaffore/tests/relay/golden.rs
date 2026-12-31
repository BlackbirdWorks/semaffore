//! The golden evaluation file of phase 2 (answers of semaphore's engine) through HTTP: a sample of single and bulk
//! evaluations, to prove the wiring from the request body to the answer body.

use std::collections::BTreeMap;

use rstest::rstest;
use serde_json::{Map, Value, json};

use crate::Rig;

const FLAGS: &str = include_str!("../../../semaffore-eval/tests/golden/flags.yaml");

/// The flag of the engine fixture that the loader refuses: a step with a negative percentage, which semaphore's
/// `ValidateFlags` refuses (the engine alone, which the fixture was made with, does not check it).
const REFUSED: &str = "scheduled-split";

/// The flag file without the flag the loader refuses (the whole file is refused with it).
fn served_flags() -> String {
    let (head, rest) = FLAGS
        .split_once(&format!("\n{REFUSED}:\n"))
        .unwrap_or((FLAGS, ""));
    let tail = rest
        .split_once("\nscheduled-disable:\n")
        .map_or("", |(_, tail)| tail);
    format!("{head}\nscheduled-disable:\n{tail}")
}

/// The rows of the fixture for the flags the loader serves.
fn served_evals(evals: &str) -> impl Iterator<Item = &str> {
    let refused = format!("\"flag\":\"{REFUSED}\"");
    evals.lines().filter(move |line| !line.contains(&refused))
}

fn reason(engine: &str) -> &str {
    match engine {
        "DEFAULT" => "TARGETING_MATCH",
        "TARGETING_MATCH_SPLIT" => "SPLIT",
        other => other,
    }
}

fn contexts(text: &str) -> BTreeMap<u64, (String, Map<String, Value>)> {
    text.lines()
        .map(|line| {
            let v: Value = serde_json::from_str(line).unwrap();
            let attrs = v["attrs"].as_object().cloned().unwrap_or_default();
            (
                v["id"].as_u64().unwrap(),
                (v["key"].as_str().unwrap().to_owned(), attrs),
            )
        })
        .collect()
}

fn request_context(
    key: &str,
    attrs: &Map<String, Value>,
    time: &str,
    flag_list: Option<&[String]>,
) -> Value {
    let mut context = attrs.clone();
    context.insert("targetingKey".to_owned(), json!(key));
    let mut reserved = Map::new();
    reserved.insert("currentDateTime".to_owned(), json!(time));
    if let Some(list) = flag_list {
        reserved.insert("flagList".to_owned(), json!(list));
    }
    context.insert("semaphore".to_owned(), Value::Object(reserved));
    json!({ "context": context })
}

fn numbers_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| numbers_equal(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| numbers_equal(v, w)))
        }
        _ => a == b,
    }
}

async fn rig() -> Rig {
    Rig::start(
        &[
            (
                "flagsets/golden.yaml",
                "name: golden\npublic: true\nflags:\n  - key: golden-flags.yaml\n".to_owned(),
            ),
            ("golden-flags.yaml", served_flags()),
        ],
        "",
    )
    .await
}

#[rstest]
#[case::golden(
    include_str!("../../../semaffore-eval/tests/golden/contexts.jsonl"),
    include_str!("../../../semaffore-eval/tests/golden/eval.jsonl")
)]
#[tokio::test]
async fn single_evaluations_agree_with_the_golden_file(
    #[case] contexts_text: &str,
    #[case] evals_text: &str,
) {
    let rig = Box::pin(rig()).await;
    let contexts = contexts(contexts_text);
    let (mut compared, mut bad) = (0_usize, Vec::new());
    for line in served_evals(evals_text).step_by(23) {
        let want: Value = serde_json::from_str(line).unwrap();
        let flag = want["flag"].as_str().unwrap();
        let (key, attrs) = &contexts[&want["ctx"].as_u64().unwrap()];
        let body = request_context(key, attrs, want["time"].as_str().unwrap(), None);
        let response = rig
            .client
            .post(rig.url(&format!("/ofrep/v1/evaluate/flags/{flag}")))
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let got: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        compared = compared.saturating_add(1);
        if want["reason"] == "ERROR" {
            if status != 400 || got["errorCode"] != want["errorCode"] {
                bad.push(format!("{line}\n   got {status} {got}"));
            }
            continue;
        }
        let want_value = if want["reason"] == "DISABLED" {
            Value::Null
        } else {
            want["value"].clone()
        };
        let ok = status == 200
            && got["variant"] == want["variation"]
            && got["reason"].as_str() == Some(reason(want["reason"].as_str().unwrap()))
            && numbers_equal(got.get("value").unwrap_or(&Value::Null), &want_value)
            && got["metadata"]["semaphore_cacheable"]
                .as_bool()
                .unwrap_or(false)
                == want["cacheable"].as_bool().unwrap();
        if !ok {
            bad.push(format!("{line}\n   got {status} {got}"));
        }
    }
    eprintln!(
        "golden single through HTTP: compared {compared}, different {}",
        bad.len()
    );
    assert!(compared > 1000);
    assert!(
        bad.is_empty(),
        "{}",
        bad.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
    rig.stop().await;
}

#[rstest]
#[case::golden(
    include_str!("../../../semaffore-eval/tests/golden/contexts.jsonl"),
    include_str!("../../../semaffore-eval/tests/golden/eval.jsonl")
)]
#[tokio::test]
async fn bulk_evaluations_agree_with_the_golden_file(
    #[case] contexts_text: &str,
    #[case] evals_text: &str,
) {
    let rig = Box::pin(rig()).await;
    let contexts = contexts(contexts_text);
    let mut groups: BTreeMap<(u64, String), Vec<Value>> = BTreeMap::new();
    for line in served_evals(evals_text) {
        let want: Value = serde_json::from_str(line).unwrap();
        groups
            .entry((
                want["ctx"].as_u64().unwrap(),
                want["time"].as_str().unwrap().to_owned(),
            ))
            .or_default()
            .push(want);
    }
    let (mut compared, mut bad) = (0_usize, Vec::new());
    for ((ctx, time), wants) in groups.iter().step_by(11) {
        let (key, attrs) = &contexts[ctx];
        let list: Vec<String> = wants
            .iter()
            .map(|w| w["flag"].as_str().unwrap().to_owned())
            .collect();
        let body = request_context(key, attrs, time, Some(&list));
        let response = rig
            .client
            .post(rig.url("/ofrep/v1/evaluate/flags"))
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        let got: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        let items: BTreeMap<&str, &Value> = got["flags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| (i["key"].as_str().unwrap(), i))
            .collect();
        for want in wants {
            compared = compared.saturating_add(1);
            let item = items.get(want["flag"].as_str().unwrap());
            let ok = item.is_some_and(|item| {
                if want["reason"] == "ERROR" {
                    item["reason"] == "ERROR" && item["errorCode"] == want["errorCode"]
                } else {
                    let want_value = if want["reason"] == "DISABLED" {
                        Value::Null
                    } else {
                        want["value"].clone()
                    };
                    item["variant"] == want["variation"]
                        && item["reason"].as_str() == Some(reason(want["reason"].as_str().unwrap()))
                        && numbers_equal(item.get("value").unwrap_or(&Value::Null), &want_value)
                }
            });
            if !ok {
                bad.push(format!("{want}\n   got {item:?}"));
            }
        }
    }
    eprintln!(
        "golden bulk through HTTP: compared {compared}, different {}",
        bad.len()
    );
    assert!(compared > 500);
    assert!(
        bad.is_empty(),
        "{}",
        bad.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
    rig.stop().await;
}
