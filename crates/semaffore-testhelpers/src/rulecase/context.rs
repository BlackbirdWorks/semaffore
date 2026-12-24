//! Evaluation contexts: nested data, numbers at the edges, long texts.

use arbitrary::{Arbitrary, Result, Unstructured};
use serde_json::{Map, Value, json};

/// The attributes that a generated context sets and a generated rule reads.
pub const NAMES: &[&str] = &["a", "b", "items", "obj"];

/// Deepest nesting of generated data, under the 128 levels that the JSON reader accepts.
const MAX_DATA_DEPTH: usize = 100;
/// Most copies of one element in a generated list, and of one piece in a generated text.
const MAX_COPIES: usize = 3000;

/// A number, a text or another scalar. The first variant is what no more input gives.
#[derive(Debug, Arbitrary)]
enum Scalar {
    Null,
    Bool(bool),
    Small(i8),
    Int(i64),
    Float(f64),
    EdgeNumber(u8),
    EdgeText(u8),
    Text(String),
    LongText(u8, u16),
}

/// A number at an edge of its type, or one where a float and an integer compare differently.
fn edge_number(pick: usize) -> Value {
    let numbers = [
        json!(0),
        json!(-0.0),
        json!(i64::MIN),
        json!(i64::MAX),
        json!(u64::MAX),
        json!(9_007_199_254_740_993_i64),
        json!(5.5),
        json!(5),
        json!(f64::MAX),
        json!(f64::MIN_POSITIVE),
        json!(1e30),
        json!(-1e-300),
    ];
    cycle(&numbers, pick).unwrap_or_default()
}

/// Item `pick` of `items`, counted round.
pub(super) fn cycle<T: Clone>(items: &[T], pick: usize) -> Option<T> {
    items.iter().cycle().nth(pick).cloned()
}

/// A scalar of the context or of a rule.
///
/// # Errors
/// When the input is used up.
pub fn scalar(input: &mut Unstructured<'_>) -> Result<Value> {
    let texts = [
        "",
        "0",
        " 5 ",
        "5.5",
        "NaN",
        "-Inf",
        "1e999",
        "null",
        "true",
        "é€😀",
        "a.b",
        "1.2.3",
    ];
    let pieces = ["x", "7", ".", "a.", "é"];
    Ok(match input.arbitrary()? {
        Scalar::Null => Value::Null,
        Scalar::Bool(value) => json!(value),
        Scalar::Small(value) => json!(value),
        Scalar::Int(value) => json!(value),
        // a float that is not finite has no JSON form and becomes null
        Scalar::Float(value) => json!(value),
        Scalar::EdgeNumber(pick) => edge_number(pick.into()),
        Scalar::EdgeText(pick) => json!(cycle(&texts, pick.into())),
        Scalar::Text(value) => json!(value),
        Scalar::LongText(pick, copies) => {
            let piece = cycle(&pieces, pick.into()).unwrap_or_default();
            json!(piece.repeat(usize::from(copies) % MAX_COPIES))
        }
    })
}

/// A value of the context.
fn data(input: &mut Unstructured<'_>, depth: usize) -> Result<Value> {
    if depth == 0 {
        return scalar(input);
    }
    let below = depth.saturating_sub(1);
    Ok(match input.int_in_range(0..=5_u8)? {
        0..=2 => scalar(input)?,
        3 => {
            let length = input.int_in_range(0..=4_usize)?;
            (0..length)
                .map(|_| data(input, below))
                .collect::<Result<_>>()?
        }
        4 => {
            let mut members = Map::new();
            for name in NAMES {
                if input.arbitrary()? {
                    members.insert((*name).to_owned(), data(input, below)?);
                }
            }
            Value::Object(members)
        }
        _ => {
            let item = data(input, below)?;
            // many copies of a large element would only fill the memory of the test
            let most = MAX_COPIES
                .checked_div(item.to_string().len())
                .unwrap_or(MAX_COPIES);
            json!(vec![item; input.int_in_range(0..=most)?])
        }
    })
}

/// The attributes of an evaluation context.
///
/// # Errors
/// When the input is used up.
pub fn attributes(input: &mut Unstructured<'_>) -> Result<Map<String, Value>> {
    let mut attributes = Map::new();
    for name in NAMES {
        let mut value = data(input, 4)?;
        if input.ratio(1, 8)? {
            for _ in 0..input.int_in_range(0..=MAX_DATA_DEPTH.saturating_sub(5))? {
                value = json!([value]);
            }
        }
        attributes.insert((*name).to_owned(), value);
    }
    Ok(attributes)
}
