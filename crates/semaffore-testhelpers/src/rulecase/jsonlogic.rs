//! JSON Logic rules built from the operators, and the bounds of every evaluation.

use std::cell::RefCell;

use arbitrary::{Result, Unstructured};
use semaffore_rules::jsonlogic::Usage;
use semaffore_rules::jsonlogic::{
    BYTES_PER_STEP, MAX_JSON_DEPTH, MAX_JSONLOGIC_NODES, MAX_PRODUCED_BYTES, MAX_STEPS,
    MAX_WEIGHT_PER_BYTE, WEIGHT_SLACK,
};
use semaffore_rules::{EvalContext, EvalError, JsonLogic, Match};
use serde_json::{Map, Value, json};

use super::context::{attributes, scalar};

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
const VARIABLES: &[&str] = &[
    "a",
    "b",
    "items",
    "obj",
    "",
    ".a",
    "obj.a",
    "items.0",
    "items.0.0",
    "current",
    "accumulator",
    "accumulator.0",
    "valueType",
    "missing",
    "key",
    "targetingKey",
    "anonymous",
];
/// Levels of the grammar: the deepest documents are over the nesting limit of the engine, most are under it.
const DEPTH: usize = 20;

/// A rule and the attributes it is evaluated on.
#[derive(Debug)]
pub struct Case {
    /// The rule.
    pub rule: Value,
    /// The attributes of the evaluation context.
    pub context: Map<String, Value>,
}

/// The work done and the memory made by one evaluation of `logic` are inside a stated multiple of what was charged.
///
/// # Panics
/// When they are not: something was done that was not charged.
pub fn assert_in_budget(logic: &JsonLogic, usage: Usage) {
    assert!(usage.steps <= MAX_STEPS, "{usage:?}");
    assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{usage:?}");
    let evaluated = logic
        .nodes()
        .saturating_add(usage.steps)
        .saturating_mul(MAX_JSON_DEPTH);
    assert!(usage.evaluated <= evaluated, "work not charged: {usage:?}");
    let built = usage.bytes.saturating_mul(2).saturating_add(
        usage
            .steps
            .saturating_add(usage.evaluated)
            .saturating_mul(BYTES_PER_STEP),
    );
    assert!(usage.built <= built, "memory not charged: {usage:?}");
}

/// `{name: operand}`.
fn operation(name: &str, operand: Value) -> Value {
    Value::Object(Map::from_iter([(name.to_owned(), operand)]))
}

fn operands(input: &mut Unstructured<'_>, depth: usize) -> Result<Vec<Value>> {
    let count = input.int_in_range(0..=4_usize)?;
    (0..count).map(|_| expression(input, depth)).collect()
}

/// One expression. Written by hand and not derived: a derived recursive type has no bound on its depth, and the test
/// itself would run out of stack.
fn expression(input: &mut Unstructured<'_>, depth: usize) -> Result<Value> {
    if depth == 0 || input.is_empty() {
        return scalar(input);
    }
    let below = depth.saturating_sub(1);
    let variable = |input: &mut Unstructured<'_>| input.choose(VARIABLES).copied();
    Ok(match input.int_in_range(0..=15_u8)? {
        0 | 1 => scalar(input)?,
        2 | 3 => json!({ "var": variable(input)? }),
        4 => json!({ "var": [variable(input)?, expression(input, below)?] }),
        5 => {
            json!({ "var": [variable(input)?, expression(input, below)?, expression(input, below)?] })
        }
        6 => json!({ "var": expression(input, below)? }),
        7 => json!(operands(input, below)?),
        8 => json!({ "a": expression(input, below)?, "b": 1 }),
        9 => {
            let item = scalar(input)?;
            json!(vec![item; input.int_in_range(0..=64_usize)?])
        }
        10 => operation(input.choose(OPERATORS)?, expression(input, below)?),
        11 | 12 => {
            let name = input.choose(ARRAY_OPERATORS)?;
            let mut list = vec![expression(input, below)?, expression(input, below)?];
            if *name == "reduce" || input.ratio(1, 8)? {
                list.push(expression(input, below)?);
            }
            operation(name, json!(list))
        }
        _ => operation(input.choose(OPERATORS)?, json!(operands(input, below)?)),
    })
}

/// A rule with membership terms: `inSegment` is only an operand of `and`, `or`, `!` and `!!`.
fn skeleton(input: &mut Unstructured<'_>, depth: usize) -> Result<Value> {
    if depth == 0 || input.is_empty() {
        return Ok(json!({ "inSegment": [{ "var": "key" }, "beta"] }));
    }
    let below = depth.saturating_sub(1);
    Ok(match input.int_in_range(0..=5_u8)? {
        0 => {
            let segment = input.choose(&["beta", "gamma", "Not a name"])?;
            json!({ "inSegment": [{ "var": input.choose(&["key", "a", "obj.a"])? }, segment] })
        }
        1 => operation(
            input.choose(&["!", "!!"])?,
            json!([skeleton(input, below)?]),
        ),
        2 => expression(input, below)?,
        _ => operation(
            input.choose(&["and", "or"])?,
            json!([skeleton(input, below)?, skeleton(input, below)?]),
        ),
    })
}

impl Case {
    /// A case from the bytes of a fuzzer: a seed written as `{"rule": .., "context": {..}}` as it stands, all other
    /// input through the grammar.
    ///
    /// # Errors
    /// When the input is used up.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if let Ok(Value::Object(mut seed)) = serde_json::from_slice(bytes)
            && let (Some(rule), Some(Value::Object(context))) =
                (seed.remove("rule"), seed.remove("context"))
        {
            return Ok(Self { rule, context });
        }
        let mut input = Unstructured::new(bytes);
        let context = attributes(&mut input)?;
        let rule = if input.ratio(1, 6)? {
            skeleton(&mut input, 6)?
        } else {
            let list = json!([
                expression(&mut input, DEPTH)?,
                expression(&mut input, DEPTH)?,
                expression(&mut input, DEPTH)?
            ]);
            let top: Vec<&str> = OPERATORS.iter().chain(ARRAY_OPERATORS).copied().collect();
            operation(input.choose(&top)?, list)
        };
        Ok(Self { rule, context })
    }

    /// Whether the rule compiles; [`Self::check`] looks at nothing of one that does not.
    #[must_use]
    pub fn compiles(&self) -> bool {
        JsonLogic::compile(&self.rule.to_string()).is_ok()
    }

    /// Compile the rule and evaluate it with each answer that a segment can give.
    ///
    /// # Panics
    /// When a bound of the engine does not hold.
    pub fn check(&self) {
        let text = self.rule.to_string();
        let Ok((logic, terms)) = JsonLogic::compile(&text) else {
            return;
        };
        assert!(
            logic.nodes() <= MAX_JSONLOGIC_NODES,
            "{} nodes",
            logic.nodes()
        );
        let most = text
            .len()
            .saturating_mul(MAX_WEIGHT_PER_BYTE.saturating_add(1))
            .saturating_add(WEIGHT_SLACK);
        assert!(
            logic.weight() <= most,
            "weight {} of {most}",
            logic.weight()
        );

        let context = EvalContext::new(&self.context, "user-1", false);
        for answer in [
            Ok(Match::Yes),
            Ok(Match::No),
            Ok(Match::Unknown),
            Err(EvalError::NotAnObject),
        ] {
            let asked = RefCell::new(Vec::new());
            let run = || {
                logic.evaluate_counted(&context, &mut |index| {
                    asked.borrow_mut().push(index);
                    answer
                })
            };
            let (result, usage) = run();
            assert_eq!(run(), (result, usage), "the same input, another answer");
            let asked = asked.into_inner();
            assert!(
                asked.iter().all(|index| *index < terms.len()),
                "a term nobody named"
            );
            if answer.is_err() && !asked.is_empty() {
                assert_eq!(result, answer, "an error of a lookup is the answer");
            }

            assert_in_budget(&logic, usage);
            if terms.is_empty() {
                break;
            }
        }
    }
}
