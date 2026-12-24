#![no_main]

//! Fuzz target for JSON Logic answers: a rule whose answer was recorded from the library semaphore uses, inside
//! operations that must keep that answer. No other rule has a recorded answer, so the fuzzer chooses the row and the
//! operations around it.

use std::sync::LazyLock;

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use semaffore_rules::jsonlogic::{MAX_JSONLOGIC_NODES, MAX_STEPS};
use semaffore_rules::{EvalContext, NoSegments, Node, Query};
use semaffore_testhelpers::rulecase::differential;
use serde_json::{Map, Value, json};

struct Row {
    rule: Value,
    context: Map<String, Value>,
    /// `true`, `false` or `"error"`.
    want: Value,
}

/// The rows that compare the value of a rule: their answer is a boolean at every depth, or an error.
static ROWS: LazyLock<Vec<Row>> = LazyLock::new(|| {
    include_str!("../../crates/semaffore-rules/tests/jsonlogic_generated_rows.jsonl")
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        // a case of a known difference from the library is not compared
        .filter(|row| differential::known(&row["rule"], &row["context"]).is_none())
        .filter_map(|mut row| {
            let (rule, want) = if row["want"] == "error" {
                (row["rule"].take(), row["want"].take())
            } else {
                (row["pin"].take(), row["pinned"].take())
            };
            let Value::Object(context) = row["context"].take() else {
                return None;
            };
            rule.is_object().then_some(Row {
                rule,
                context,
                want,
            })
        })
        .collect()
});

/// An operation around a rule that gives the same answer.
#[derive(Arbitrary, Debug)]
enum Around {
    NotNot,
    And,
    Or,
    If,
    Same,
    Default,
    Other,
}

impl Around {
    fn wrap(self, rule: Value) -> Value {
        match self {
            Self::NotNot => json!({ "!!": [rule] }),
            Self::And => json!({ "and": [true, rule] }),
            Self::Or => json!({ "or": [false, rule] }),
            Self::If => json!({ "if": [rule, true, false] }),
            Self::Same => json!({ "===": [rule, true] }),
            Self::Default => json!({ "var": ["not in any context", rule] }),
            Self::Other => json!({ "!": [{ "!": [rule] }] }),
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let mut input = Unstructured::new(data);
    let Ok(row) = input.choose(&ROWS) else { return };
    let around: Vec<Around> = input
        .arbitrary_iter()
        .map(|all| all.flatten().take(12).collect())
        .unwrap_or_default();
    let rule = around
        .into_iter()
        .fold(row.rule.clone(), |rule, around| around.wrap(rule));
    let Ok(query) = Query::parse(&rule.to_string()) else {
        panic!("a recorded rule does not parse: {rule}");
    };
    if let Node::JsonLogic(logic) = &query.root {
        assert!(logic.nodes() <= MAX_JSONLOGIC_NODES, "{rule}");
    }
    let context = EvalContext::new(&row.context, "user", false);
    let (result, steps) = query.evaluate_counted(&context, &NoSegments);
    assert_eq!(
        query.evaluate_counted(&context, &NoSegments),
        (result, steps),
        "{rule}"
    );
    assert!(steps <= MAX_STEPS, "{rule}");
    assert!(query.terms.is_empty(), "{rule}");
    let got = query
        .matches(&context)
        .map_or_else(|_| Value::from("error"), Value::from);
    assert_eq!(got, row.want, "{rule}");
});
