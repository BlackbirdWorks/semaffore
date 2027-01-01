//! JSON Logic cases for the comparison with the library that semaphore uses.
//!
//! They have the shapes of the generator of `semaffore-rules/tests/jsonlogic/generated.rs`, drawn from bytes, so that
//! coverage guides which rules are made.
//!
//! The library does not run beside the engine, so each case is compared with a recorded answer
//! (`jsonlogic_fuzz_rows.jsonl`, `tools/golden/differential.yaml`). One decoding serves the fuzz target, the recording
//! and the replay.

use arbitrary::{Result, Unstructured};
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value, json};

/// Nesting of operators, and the number of expressions a rule is built from.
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

fn pick<'a>(input: &mut Unstructured<'_>, from: &[&'a str]) -> Result<&'a str> {
    input.choose(from).copied()
}

fn scalar(input: &mut Unstructured<'_>) -> Result<Value> {
    let numbers = [
        json!(0),
        json!(1),
        json!(-1),
        json!(2),
        json!(3),
        json!(10),
        json!(0.5),
        json!(-2.5),
        json!(100),
        json!(1e21),
    ];
    let texts = [
        "", "a", "b", "abc", "0", "1", "1.5", " 2 ", "true", "null", "é€", "user",
    ];
    Ok(match input.int_in_range(0..=10_u8)? {
        0 => Value::Null,
        1 | 2 => Value::from(input.arbitrary::<bool>()?),
        3..=6 => input.choose(&numbers)?.clone(),
        _ => Value::from(pick(input, &texts)?),
    })
}

fn scalars(input: &mut Unstructured<'_>) -> Result<Vec<Value>> {
    (0..input.int_in_range(0..=3_u8)?)
        .map(|_| scalar(input))
        .collect()
}

fn var(input: &mut Unstructured<'_>) -> Result<Value> {
    Ok(json!({ "var": pick(input, NAMES)? }))
}

fn object(op: &str, operand: Value) -> Value {
    let mut map = Map::new();
    map.insert(op.to_owned(), operand);
    Value::Object(map)
}

struct Grammar {
    left: u32,
}

impl Grammar {
    fn list(&mut self, input: &mut Unstructured<'_>, depth: u32, count: u8) -> Result<Vec<Value>> {
        (0..count).map(|_| self.expression(input, depth)).collect()
    }

    fn expression(&mut self, input: &mut Unstructured<'_>, depth: u32) -> Result<Value> {
        self.left = self.left.saturating_sub(1);
        let kind = if depth >= DEPTH || self.left == 0 {
            input.int_in_range(0..=7_u8)?
        } else {
            input.int_in_range(0..=25_u8)?
        };
        let next = depth.saturating_add(1);
        Ok(match kind {
            0..=3 => scalar(input)?,
            4..=6 => var(input)?,
            7 => Value::Array(scalars(input)?),
            8..=12 => {
                let op = pick(input, OPERATORS)?;
                object(op, Value::Array(self.list(input, next, 2)?))
            }
            13..=15 => {
                let op = pick(input, OPERATORS)?;
                let count = input.int_in_range(0..=3_u8)?;
                object(op, Value::Array(self.list(input, next, count)?))
            }
            16 => {
                let op = pick(input, OPERATORS)?;
                object(op, self.expression(input, next)?)
            }
            17..=20 => {
                let op = pick(input, ARRAY_OPERATORS)?;
                self.array(input, next, op)?
            }
            21 => json!({ "var": [pick(input, NAMES)?, self.expression(input, next)?] }),
            22 => {
                let name = pick(input, NAMES)?;
                let default = scalar(input)?;
                json!({ "var": [name, default, self.expression(input, next)?] })
            }
            // names of a `var` that are not text: the library fails on most of them
            23 => input
                .choose(&[
                    json!({ "var": null }),
                    json!({ "var": true }),
                    json!({ "var": false }),
                    json!({ "var": [true] }),
                    json!({ "var": [null] }),
                    json!({ "var": [] }),
                    json!({ "var": [["a"]] }),
                    json!({ "var": { "a": 1, "b": 2 } }),
                ])?
                .clone(),
            _ => {
                let count = input.int_in_range(0..=2_u8)?;
                Value::Array(self.list(input, next, count)?)
            }
        })
    }

    /// An array operator. The library fails on most ill-shaped operands, so the shapes that answer are drawn more
    /// often.
    fn array(&mut self, input: &mut Unstructured<'_>, depth: u32, op: &str) -> Result<Value> {
        let subject = match input.int_in_range(0..=6_u8)? {
            0 | 1 => json!({ "var": "items" }),
            2 | 3 => Value::Array(scalars(input)?),
            4 => self.expression(input, depth)?,
            5 => json!({ "var": pick(input, &["obj", "many", "named", "empty"])? }),
            _ => json!([var(input)?]),
        };
        let mut operands = vec![subject, self.expression(input, depth)?];
        if input.arbitrary()? {
            operands.push(self.expression(input, depth)?);
        }
        Ok(object(op, Value::Array(operands)))
    }
}

fn context(input: &mut Unstructured<'_>) -> Result<Value> {
    Ok(json!({
        "a": scalar(input)?, "b": scalar(input)?, "c": scalar(input)?,
        "items": scalars(input)?, "obj": { "x": scalar(input)? },
        // objects of several keys, with an operator name as the key, and empty
        "many": { "a": 1, "b": 2 }, "named": { "merge": [1] }, "empty": {},
    }))
}

/// The rule and the context that `data` stands for. Missing bytes read as zero, so every input is a case.
#[must_use]
pub fn case(data: &[u8]) -> Option<(Value, Value)> {
    let mut input = Unstructured::new(data);
    let context = context(&mut input).ok()?;
    let mut grammar = Grammar { left: NODES };
    // an operator at the top: any other document is read as the query language
    let last = OPERATORS
        .len()
        .checked_add(ARRAY_OPERATORS.len())?
        .checked_sub(1)?;
    let index = input.int_in_range(0..=last).ok()?;
    let rule = if let Some(op) = OPERATORS.get(index) {
        let count = input.int_in_range(1..=3_u8).ok()?;
        let operands = grammar.list(&mut input, 1, count).ok()?;
        object(op, Value::Array(operands))
    } else {
        let op = ARRAY_OPERATORS.get(index.checked_sub(OPERATORS.len())?)?;
        grammar.array(&mut input, 1, op).ok()?
    };
    Some((rule, context))
}

/// A difference from the library that is known and left. A case of one is not compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Known {
    /// Short name.
    pub name: &'static str,
    /// Why it is left.
    pub reason: &'static str,
}

/// The library rewrites a `var` inside another operation of a written list; the engine leaves it as written.
pub const OPERATION_IN_WRITTEN_LIST: Known = Known {
    name: "operation-in-written-list",
    reason: "closing it means rewriting operations inside a written list at every evaluation",
};

/// A list or an object that the data puts into a written list acts as `{}` in the engine; the library reads it as a
/// value it cannot take apart, and can fail on it.
pub const DATA_LIST_IN_WRITTEN_LIST: Known = Known {
    name: "data-list-in-written-list",
    reason: "closing it means modelling a value that the library cannot read",
};

/// Every known difference. Each has a row in `semaffore-rules/tests/jsonlogic/differential.rs`.
pub const KNOWN: &[Known] = &[OPERATION_IN_WRITTEN_LIST, DATA_LIST_IN_WRITTEN_LIST];

/// The known difference that `rule` can meet on `context`.
///
/// It needs a written subject list inside the rule of `filter`, `all`, `some` or `none`. An operation on a `var` in that
/// list is one; a `var` on its own is one only where the value it names can be a list or an object.
#[must_use]
pub fn known(rule: &Value, context: &Value) -> Option<Known> {
    let scope = Scope {
        context,
        binding: Binding::Outside,
        root: true,
        scalars: true,
    };
    find(rule, scope)
}

/// Where the outermost `filter`, `all`, `some` or `none` around a part of a rule is: its library reads the data there.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Binding {
    /// There is none.
    Outside,
    /// It reads the context.
    Context,
    /// It reads an element.
    Element,
}

/// What is known of the data where a part of a rule is evaluated.
#[derive(Clone, Copy)]
struct Scope<'c> {
    /// The context of the evaluation.
    context: &'c Value,
    /// Where the outermost `filter`, `all`, `some` or `none` around a part of a rule is.
    binding: Binding,
    /// The data is the context.
    root: bool,
    /// Every element that a `var` can be read against on the way here is a scalar.
    scalars: bool,
}

fn find(node: &Value, scope: Scope<'_>) -> Option<Known> {
    match node {
        Value::Array(list) => list.iter().find_map(|item| find(item, scope)),
        Value::Object(map) => map.iter().find_map(|(op, args)| match args.as_array() {
            Some(list) if ARRAY_OPERATORS.contains(&op.as_str()) => {
                find_in_operator(op, list, scope)
            }
            _ => find(args, scope),
        }),
        _ => None,
    }
}

/// [`find`] in the operands of an array operator: the first may be a written list, the second is its rule.
fn find_in_operator(op: &str, operands: &[Value], scope: Scope<'_>) -> Option<Known> {
    operands.iter().enumerate().find_map(|(index, operand)| {
        let written = match operand {
            Value::Array(items) if index == 0 && scope.binding != Binding::Outside => {
                written(items, scope)
            }
            _ => None,
        };
        let below = if index == 1 {
            rule_scope(op, operands, scope)
        } else {
            scope
        };
        written.or_else(|| find(operand, below))
    })
}

/// What is known of the data where the rule of an array operator is evaluated.
fn rule_scope<'c>(op: &str, operands: &[Value], scope: Scope<'c>) -> Scope<'c> {
    let mut below = scope;
    below.root = false;
    // the data of `reduce` is an object
    below.scalars = scope.scalars
        && op != "reduce"
        && operands
            .first()
            .is_some_and(|subject| scalar_elements(subject, scope));
    let binds = matches!(op, "filter" | "all" | "some" | "none");
    if binds && scope.binding == Binding::Outside {
        below.binding = if scope.root {
            Binding::Context
        } else {
            Binding::Element
        };
    }
    below
}

fn is_scalar(value: &Value) -> bool {
    !(value.is_array() || value.is_object())
}

/// True when every element of the subject list is a scalar: a written list of scalars, or a list of the context.
fn scalar_elements(subject: &Value, scope: Scope<'_>) -> bool {
    match subject {
        Value::Array(items) => items.iter().all(is_scalar),
        Value::Object(map) if scope.root && map.len() == 1 => map
            .get("var")
            .and_then(Value::as_str)
            .and_then(|name| value_of(scope.context, name))
            .and_then(Value::as_array)
            .is_some_and(|items| items.iter().all(is_scalar)),
        _ => false,
    }
}

fn value_of<'c>(context: &'c Value, name: &str) -> Option<&'c Value> {
    name.split('.')
        .filter(|part| !part.is_empty())
        .try_fold(context, |value, part| match value {
            Value::Array(list) => list.get(part.parse::<usize>().ok()?),
            _ => value.get(part),
        })
}

/// True when `{"var": operand}` can give a list or an object in `scope`.
fn can_be_a_list(operand: &Value, scope: Scope<'_>) -> bool {
    let (name, default) = match operand {
        Value::Array(list) => (list.first(), list.get(1).filter(|_| list.len() == 2)),
        _ => (Some(operand), None),
    };
    let Some(name) = name.and_then(Value::as_str) else {
        return true;
    };
    if default.is_some_and(|value| !is_scalar(value)) {
        return true;
    }
    // the library reads the context once for such a name, before it goes through the list
    if scope.binding == Binding::Context
        && !name.is_empty()
        && !name.starts_with('.')
        && let Some(value) = value_of(scope.context, name).filter(|value| !value.is_null())
    {
        return !is_scalar(value);
    }
    !scope.scalars
}

fn written(items: &[Value], scope: Scope<'_>) -> Option<Known> {
    items.iter().find_map(|item| match item {
        Value::Array(list) => written(list, scope),
        Value::Object(map) if map.len() == 1 => map.get("var").map_or_else(
            || has_var(item).then_some(OPERATION_IN_WRITTEN_LIST),
            |operand| can_be_a_list(operand, scope).then_some(DATA_LIST_IN_WRITTEN_LIST),
        ),
        _ => None,
    })
}

fn has_var(node: &Value) -> bool {
    match node {
        Value::Array(list) => list.iter().any(has_var),
        Value::Object(map) => map.contains_key("var") || map.values().any(has_var),
        _ => false,
    }
}

/// What the engine answers: a boolean, `"error"` or `"invalid"`, as the recording writes the library's.
#[must_use]
pub fn answer(rule: &Value, context: &Value) -> Value {
    let Ok(query) = Query::parse(&rule.to_string()) else {
        return Value::from("invalid");
    };
    let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
    query
        .matches(&EvalContext::new(&attributes, "user", false))
        .map_or_else(|_| Value::from("error"), Value::from)
}

/// The key a recorded row is found by.
#[must_use]
pub fn key(rule: &Value, context: &Value) -> String {
    format!("{rule} {context}")
}

/// How the engine differs from a recorded row, `None` when it does not. A row of an answer that changes from run to
/// run in the library (`unstable`) is no answer to compare with.
#[must_use]
pub fn difference(row: &Value) -> Option<String> {
    let context = &row["context"];
    let mut checks = vec![(&row["rule"], &row["want"])];
    if let Some(pin) = row.get("pin") {
        checks.push((pin, &row["pinned"]));
    }
    checks.into_iter().find_map(|(rule, want)| {
        let got = answer(rule, context);
        (*want != "unstable" && got != *want)
            .then(|| format!("{rule} {context}: want {want} got {got}"))
    })
}
