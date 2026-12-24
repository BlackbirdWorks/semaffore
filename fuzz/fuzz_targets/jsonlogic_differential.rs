#![no_main]

//! Fuzz target for JSON Logic rules against the library semaphore uses. Coverage guides which rules are made. The
//! library does not run here: a case that has a recorded answer must give it, every other one must hold the limits.
//! `tools/golden/differential.sh` records the answers for the cases a run kept and compares them.

use std::collections::HashMap;
use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use semaffore_rules::jsonlogic::{MAX_JSONLOGIC_NODES, MAX_STEPS};
use semaffore_rules::{EvalContext, NoSegments, Node, Query};
use serde_json::{Map, Value};

#[path = "../../crates/semaffore-testhelpers/src/rulecase/differential.rs"]
mod differential;

static ROWS: LazyLock<HashMap<String, Value>> = LazyLock::new(|| {
    include_str!("../../crates/semaffore-rules/tests/jsonlogic_fuzz_rows.jsonl")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row.get("rule").is_some())
        .map(|row| (differential::key(&row["rule"], &row["context"]), row))
        .collect()
});

fuzz_target!(|data: &[u8]| {
    let Some((rule, context)) = differential::case(data) else {
        return;
    };
    let context_json = context;
    let context = &context_json;
    let answer = differential::answer(&rule, context);
    assert_eq!(differential::answer(&rule, context), answer, "{rule}");
    if let Ok(query) = Query::parse(&rule.to_string()) {
        if let Node::JsonLogic(logic) = &query.root {
            assert!(logic.nodes() <= MAX_JSONLOGIC_NODES, "{rule}");
        }
        let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
        let context = EvalContext::new(&attributes, "user", false);
        let (_, steps) = query.evaluate_counted(&context, &NoSegments);
        assert!(steps <= MAX_STEPS, "{rule}");
        assert!(query.terms.is_empty(), "{rule}");
    }
    if let Some(known) = differential::known(&rule, &context_json) {
        assert!(differential::KNOWN.contains(&known), "{}", known.name);
    } else if let Some(row) = ROWS.get(&differential::key(&rule, &context_json))
        && let Some(difference) = differential::difference(row)
    {
        panic!("{difference}");
    }
});
