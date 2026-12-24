//! Generated JSON Logic expressions against the answers of the library semaphore uses.
//!
//! A `proptest` strategy with a fixed seed builds the rules and contexts, bounded in depth and size.
//! `jsonlogic_generated_rows.jsonl` holds, for the same cases in the same order, what
//! `jsonlogic.ApplyInterface` answered (`tools/golden/jsonlogic/main.go`, which also says how to record them again
//! after a change of the generator); its first line names the semaphore version they came from. `want` is the truthiness of the result,
//! `"error"` or `"invalid"`; `pin` is the rule wrapped in `===` against the value the library returned,
//! so the value is compared too and not only its truthiness.
//!
//! Known and left, so a new seed or a larger count can draw it: in a list written in a rule inside
//! `filter`, `all`, `some` or `none`, the library also rewrites a `var` that is an operand of another
//! operation of that list; this relay leaves that operation as written. In the same place, a list that the data puts
//! into the written list acts as `{}` here.

use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value, json};

const SEED: [u8; 32] = *b"semaffore jsonlogic generator 01";
const CASES: usize = 1500;
/// Nesting of operators and the number of nodes that the strategy aims at.
const DEPTH: u32 = 4;
const NODES: u32 = 24;

const OPERATORS: &[&str] = &[
    "==",
    "!=",
    "===",
    "!==",
    "<",
    "<=",
    ">",
    ">=",
    "in",
    "!",
    "!!",
    "+",
    "-",
    "*",
    "/",
    "%",
    "min",
    "max",
    "abs",
    "cat",
    "missing",
    "missing_some",
    "contains_all",
    "contains_any",
    "contains_none",
    "merge",
    "substr",
    "set",
    "and",
    "or",
    "if",
    "?:",
    "var",
];
const ARRAY_OPERATORS: &[&str] = &["map", "filter", "reduce", "all", "some", "none"];
const NAMES: &[&str] = &[
    "a",
    "b",
    "c",
    "items",
    "obj",
    "many",
    "obj.x",
    "items.0",
    "x",
    "",
    ".x",
    "current",
    "accumulator",
    "missing",
    "key",
    "targetingKey",
    "anonymous",
];

fn scalar() -> impl Strategy<Value = Value> {
    let numbers = [0.0, 1.0, -1.0, 2.0, 3.0, 10.0, 0.5, -2.5, 100.0, 1e21];
    let texts = [
        "", "a", "b", "abc", "0", "1", "1.5", " 2 ", "true", "null", "é€", "user",
    ];
    prop_oneof![
        1 => Just(Value::Null),
        2 => any::<bool>().prop_map(Value::from),
        4 => prop::sample::select(numbers.to_vec()).prop_map(number),
        4 => prop::sample::select(texts.to_vec()).prop_map(Value::from),
    ]
}

/// A whole number is written without a fraction, as a flag file writes it.
fn number(value: f64) -> Value {
    format!("{value}")
        .parse::<i64>()
        .map_or_else(|_| Value::from(value), Value::from)
}

fn name() -> impl Strategy<Value = &'static str> {
    prop::sample::select(NAMES.to_vec())
}

fn object(op: &str, operand: Value) -> Value {
    let mut map = Map::new();
    map.insert(op.to_owned(), operand);
    Value::Object(map)
}

/// Names of a `var` that are not text: the library fails on most of them.
fn odd_name() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        Just(json!([true])),
        Just(json!([null])),
        Just(json!([])),
        Just(json!([["a"]])),
        Just(json!({ "a": 1, "b": 2 })),
    ]
}

fn expression() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        4 => scalar(),
        3 => name().prop_map(|n| json!({ "var": n })),
        1 => prop::collection::vec(scalar(), 0..4).prop_map(Value::Array),
    ];
    leaf.prop_recursive(DEPTH, NODES, 4, |inner| {
        let operator = prop::sample::select(OPERATORS.to_vec());
        let array = prop::sample::select(ARRAY_OPERATORS.to_vec());
        // the library fails on most ill-shaped operands, so the shapes that answer are drawn more often
        let subject = prop_oneof![
            2 => Just(json!({ "var": "items" })),
            2 => prop::collection::vec(scalar(), 0..4).prop_map(Value::Array),
            1 => inner.clone(),
            1 => prop::sample::select(vec!["obj", "many", "named", "empty"])
                .prop_map(|n| json!({ "var": n })),
            1 => name().prop_map(|n| json!([{ "var": n }])),
        ];
        prop_oneof![
            6 => (operator.clone(), prop::collection::vec(inner.clone(), 2))
                .prop_map(|(op, args)| object(op, Value::Array(args))),
            3 => (operator.clone(), prop::collection::vec(inner.clone(), 0..4))
                .prop_map(|(op, args)| object(op, Value::Array(args))),
            1 => (operator, inner.clone()).prop_map(|(op, arg)| object(op, arg)),
            3 => (array, subject, inner.clone(), prop::option::of(inner.clone()))
                .prop_map(|(op, subject, rule, init)| {
                    let mut args = vec![subject, rule];
                    args.extend(init);
                    object(op, Value::Array(args))
                }),
            1 => (name(), inner.clone())
                .prop_map(|(n, default)| json!({ "var": [n, default] })),
            1 => (name(), scalar(), inner.clone())
                .prop_map(|(n, default, extra)| json!({ "var": [n, default, extra] })),
            1 => odd_name().prop_map(|n| json!({ "var": n })),
            1 => prop::collection::vec(inner, 0..3).prop_map(Value::Array),
        ]
    })
}

/// An operator at the top: any other document is read as the query language.
fn rule() -> impl Strategy<Value = Value> {
    let top: Vec<&str> = OPERATORS.iter().chain(ARRAY_OPERATORS).copied().collect();
    (
        prop::sample::select(top),
        prop::collection::vec(expression(), 1..4),
    )
        .prop_map(|(op, args)| object(op, Value::Array(args)))
}

fn context() -> impl Strategy<Value = Value> {
    let list = || prop::collection::vec(scalar(), 0..4);
    (scalar(), scalar(), scalar(), list(), scalar()).prop_map(|(a, b, c, items, x)| {
        json!({
            "a": a, "b": b, "c": c, "items": items, "obj": { "x": x },
            // objects of several keys, with an operator name as the key, and empty
            "many": { "a": 1, "b": 2 }, "named": { "merge": [1] }, "empty": {},
        })
    })
}

/// The same cases on every run and every machine.
fn cases() -> Vec<(Value, Value)> {
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &SEED);
    let mut runner = TestRunner::new_with_rng(Config::default(), rng);
    let strategy = (rule(), context());
    (0..CASES)
        .filter_map(|_| strategy.new_tree(&mut runner).ok())
        .map(|tree| tree.current())
        .collect()
}

fn answer(rule: &Value, context: &Value) -> Value {
    let Ok(query) = Query::parse(&rule.to_string()) else {
        return Value::from("invalid");
    };
    let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
    query
        .matches(&EvalContext::new(&attributes, "user", false))
        .map_or_else(|_| Value::from("error"), Value::from)
}

#[test]
#[cfg_attr(miri, ignore = "writes a file, which Miri isolation refuses")]
fn generated_expressions_answer_as_the_library() {
    let cases = cases();
    let inputs: Vec<String> = cases
        .iter()
        .map(|(rule, context)| json!({ "rule": rule, "context": context }).to_string())
        .collect();
    let written = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("jsonlogic_inputs.jsonl");
    std::fs::write(&written, inputs.join("\n")).unwrap();

    let mut lines = include_str!("jsonlogic_generated_rows.jsonl").lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    let rows: Vec<Value> = lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let stale = "the generator and the recorded rows differ: record them again";
    assert_eq!(
        rows.len(),
        cases.len(),
        "{stale}, from {}",
        written.display()
    );

    let mut failures = Vec::new();
    for (row, (rule, context)) in
        semaffore_testhelpers::sample(rows.into_iter().zip(cases).collect(), 30)
    {
        assert!(
            row["rule"] == rule && row["context"] == context,
            "{stale}, from {}",
            written.display()
        );
        let mut checks = vec![(&rule, &row["want"])];
        if let Some(pin) = row.get("pin") {
            checks.push((pin, &row["pinned"]));
        }
        for (rule, want) in checks {
            let got = answer(rule, &context);
            if got != *want {
                failures.push(format!("{rule} {context}: want {want} got {got}"));
                break;
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
