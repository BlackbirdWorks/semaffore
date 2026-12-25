//! Golden parity for segment rules: every line of `golden_segments/eval.jsonl` was produced by semaphore's engine with
//! an in-memory segment provider (`tools/golden/segments`); the Rust engine, fed from the same members through the
//! segment core and a store double, must give the same answer in every field.

use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_config::Layout;
use semaffore_core::segments::{SegmentSetup, Segments, Store, default_key};
use semaffore_core::trace::Trace;
use semaffore_eval::{Context, EvalInputs, PreparedFlag, Queries, SegmentStatus, evaluate};
use semaffore_rules::EvalContext;
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore};
use serde_json::{Map, Value};

const FLAGS: &str = include_str!("golden_segments/flags.yaml");
const MEMBERS: &str = include_str!("golden_segments/members.json");
const CONTEXTS: &str = include_str!("golden_segments/contexts.jsonl");
const EVALS: &str = include_str!("golden_segments/eval.jsonl");

#[cfg(test)]
fn segments(members: &BTreeMap<String, Vec<String>>, down: bool) -> Segments {
    let memory = MemoryStore::new();
    for (name, ids) in members {
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        memory.put_set(&default_key("", name, Layout::Set), &ids);
    }
    memory.set_down(down);
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        states: semaffore_core::segments::ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let vip = members.get("vip").cloned().unwrap_or_default().join(", ");
    let yaml = format!(
        "segments:
  - {{name: beta-users, connection: v, mode: lookup}}
  - {{name: churned, connection: v, mode: lookup}}
  - {{name: vip, members: [{vip}]}}
  - {{name: gone, connection: v, mode: lookup}}
  - {{name: gone-unk, connection: v, mode: lookup, missingKey: unknown, onError: unknown}}
  - {{name: gone-mem, connection: v, mode: lookup, missingKey: unknown, onError: member}}
  - {{name: err-member, connection: v, mode: lookup, onError: member}}
  - {{name: err-unknown, connection: v, mode: lookup, onError: unknown}}
"
    );
    setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&yaml))
            .unwrap()
            .segments,
    )
}

fn text(line: &Value, field: &str) -> String {
    line.get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn segment_rules_agree_with_semaphore() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let members: BTreeMap<String, Vec<String>> = serde_json::from_str(MEMBERS).unwrap();
    let healthy = segments(&members, false);
    let down = segments(&members, true);
    let mut contexts: BTreeMap<u64, (String, Map<String, Value>)> = BTreeMap::new();
    for line in CONTEXTS.lines() {
        let v: Value = serde_json::from_str(line).unwrap();
        let attrs = v["attrs"].as_object().cloned().unwrap_or_default();
        contexts.insert(v["id"].as_u64().unwrap(), (text(&v, "key"), attrs));
    }
    let mut bad: BTreeMap<&str, usize> = BTreeMap::new();
    let mut samples: Vec<String> = Vec::new();
    let mut total = 0_usize;
    let mut reached = 0_usize;
    for line in EVALS.lines() {
        total += 1;
        let want: Value = serde_json::from_str(line).unwrap();
        let name = text(&want, "flag");
        let (key, attrs) = &contexts[&want["ctx"].as_u64().unwrap()];
        let ctx = Context {
            key: key.clone(),
            anonymous: false,
            attributes: attrs.clone(),
            ..Context::default()
        };
        let flag = &flags[&name];
        let segs = if name.starts_with("down-") {
            &down
        } else {
            &healthy
        };
        let terms = queries.segment_terms(flag);
        let eval_ctx = EvalContext::new(&ctx.attributes, &ctx.key, ctx.anonymous);
        let fetched = segs
            .prefetch_terms_traced(&terms, &eval_ctx, &Trace::off())
            .await;
        let prepared = PreparedFlag::new(flag.clone(), &queries);
        let got = evaluate(
            &prepared,
            &name,
            &ctx,
            EvalInputs::new(&FixedClock::epoch(), &fetched),
        );
        let status = match got.segment_status {
            SegmentStatus::None => "",
            SegmentStatus::Healthy => "HEALTHY",
            SegmentStatus::Stale => "STALE",
            SegmentStatus::NotConfigured => "NOT_CONFIGURED",
            SegmentStatus::StoreError => "STORE_ERROR",
        };
        reached += usize::from(got.segment_status != SegmentStatus::None);
        let want_rule = want.get("ruleName").and_then(Value::as_str);
        let row: [(&str, bool); 8] = [
            ("variation", got.variation == text(&want, "variation")),
            (
                "value",
                got.value.as_deref().unwrap_or(&Value::Null)
                    == want.get("value").unwrap_or(&Value::Null),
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
            ("segmentStatus", status == text(&want, "segmentStatus")),
            ("ruleName", got.evaluated_rule_name() == want_rule),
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
    assert!(total > 2_500, "golden file too small: {total}");
    assert!(reached > 1_000, "segments were barely reached: {reached}");
    assert!(
        bad.is_empty(),
        "{total} lines, mismatches {bad:?}\n{}",
        samples.join("\n")
    );
}
