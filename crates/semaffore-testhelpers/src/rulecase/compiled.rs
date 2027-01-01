//! What must hold for any text given to the two compilers, at the size limits of the engine.

use std::borrow::Cow;

use semaffore_rules::jsonlogic::{
    MAX_JSON_DEPTH, MAX_JSONLOGIC_BYTES, MAX_JSONLOGIC_NODES, MAX_PRODUCED_BYTES, MAX_STEPS,
    MAX_WEIGHT_PER_BYTE, WEIGHT_SLACK,
};
use semaffore_rules::limits::{
    MAX_LIST_ELEMENTS, MAX_NESTING_DEPTH, MAX_PATH_DEPTH, MAX_QUERY_BYTES, MAX_SEGMENT_TERMS,
    MAX_TOKENS,
};
use semaffore_rules::{EvalContext, JsonLogic, Literal, Match, NoSegments, Node, Path, Query};
use serde_json::{Map, Value, json};

use super::query::{context_text, step_bound};

/// First byte of an input that asks for a text padded to a size limit; it is no UTF-8, so no seed starts with it.
const PAD: u8 = 0xFF;

/// The text of an input: as it is, or, after the byte `0xFF` and a choice, padded with spaces to a byte limit of a rule or one
/// past it, which the fuzzer cannot reach by growing its input.
#[must_use]
pub fn text(data: &[u8]) -> Cow<'_, str> {
    let [PAD, choice, rest @ ..] = data else {
        return String::from_utf8_lossy(data);
    };
    let sizes = [
        MAX_JSONLOGIC_BYTES,
        MAX_JSONLOGIC_BYTES.saturating_add(1),
        MAX_QUERY_BYTES,
        MAX_QUERY_BYTES.saturating_add(1),
    ];
    let size = sizes
        .iter()
        .cycle()
        .nth(usize::from(*choice))
        .copied()
        .unwrap_or(MAX_JSONLOGIC_BYTES);
    let mut text = String::from_utf8_lossy(rest).into_owned();
    let missing = size.saturating_sub(text.len());
    text.extend(std::iter::repeat_n(' ', missing));
    Cow::Owned(text)
}

/// Compile `text` both ways: what is accepted is inside the stated limits, the same twice, evaluates the same twice
/// within its budget, and asks only for the segments it names.
///
/// # Panics
/// When the engine breaks a promise.
pub fn check(text: &str) {
    let attributes: Map<_, _> = Map::from_iter([
        ("a".to_owned(), json!("x")),
        ("b".to_owned(), json!([1, 2])),
    ]);
    let context = EvalContext::new(&attributes, "user-1", false);

    check_query(text, &context, &attributes);
    check_jsonlogic(text, &context);
}

fn check_query(text: &str, context: &EvalContext<'_>, attributes: &Map<String, Value>) {
    let parsed = Query::parse(text);
    assert!(parsed == Query::parse(text), "parsed differently twice");
    if let Ok(query) = parsed {
        assert!(text.len() <= MAX_QUERY_BYTES, "{} bytes", text.len());
        assert!(query.terms.len() <= MAX_SEGMENT_TERMS);
        let mut elements = 0;
        let mut tokens = 0;
        walk(&query.root, 0, &mut elements, &mut tokens);
        // no lexer here: each term is 3 tokens or more, a pair of parentheses 2, an `and` or `or` 1
        assert!(tokens <= MAX_TOKENS, "{tokens} tokens or more");
        assert!(elements <= MAX_LIST_ELEMENTS, "{elements} elements");
        let first = query.evaluate_counted(context, &NoSegments);
        assert_eq!(first, query.evaluate_counted(context, &NoSegments));
        let most = step_bound(&query, context_text(attributes, "user-1"));
        assert!(first.1 <= most, "{} of {most} steps", first.1);
    }
}

fn check_jsonlogic(text: &str, context: &EvalContext<'_>) {
    if let Ok((logic, terms)) = JsonLogic::compile(text) {
        assert!(text.len() <= MAX_JSONLOGIC_BYTES, "{} bytes", text.len());
        assert!(terms.len() <= MAX_SEGMENT_TERMS);
        assert!(logic.nodes() <= MAX_JSONLOGIC_NODES, "{}", logic.nodes());
        // the text itself is kept beside the compiled form
        let most = text
            .len()
            .saturating_mul(MAX_WEIGHT_PER_BYTE.saturating_add(1))
            .saturating_add(WEIGHT_SLACK);
        assert!(logic.weight() <= most, "{} of {most}", logic.weight());
        // the text is JSON, so its depth is what the library reads
        let depth = serde_json::from_str(text).map(|document| json_depth(&document));
        assert!(
            depth.as_ref().is_ok_and(|depth| *depth <= MAX_JSON_DEPTH),
            "nested {depth:?} levels"
        );
        let run = || {
            logic.evaluate_counted(context, &mut |index| {
                assert!(index < terms.len(), "a term nobody named");
                Ok(Match::No)
            })
        };
        let (result, usage) = run();
        assert_eq!(run(), (result, usage), "the same input, another answer");
        assert!(usage.steps <= MAX_STEPS, "{usage:?}");
        assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{usage:?}");
    }
}

fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(list) => list
            .iter()
            .map(json_depth)
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        Value::Object(map) => map
            .values()
            .map(json_depth)
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        _ => 0,
    }
}

fn path_within(path: &Path) {
    assert!(path.len() <= MAX_PATH_DEPTH, "{} names", path.len());
}

/// The tree of a query is inside the limits of its text.
fn walk(node: &Node, depth: usize, elements: &mut usize, tokens: &mut usize) {
    let own = match node {
        Node::Paren { .. } => 2,
        Node::Logical { rest, .. } => rest.len(),
        Node::Present(_) | Node::Compare { .. } | Node::Segment(_) => 3,
        Node::JsonLogic(_) => 0,
    };
    *tokens = tokens.saturating_add(own);
    match node {
        Node::Paren { inner, .. } => {
            assert!(depth < MAX_NESTING_DEPTH, "nested {depth} levels");
            walk(inner, depth.saturating_add(1), elements, tokens);
        }
        Node::Logical { first, rest } => {
            walk(first, depth, elements, tokens);
            for link in rest {
                walk(&link.operand, depth, elements, tokens);
            }
        }
        Node::Present(path) => path_within(path),
        Node::Compare { path, value, .. } => {
            path_within(path);
            let length = match value {
                Literal::Ints(list) => list.len(),
                Literal::Floats(list) => list.len(),
                Literal::Strs(list) => list.len(),
                Literal::Bool(_)
                | Literal::Null
                | Literal::Str(_)
                | Literal::Contains(_)
                | Literal::Int(_)
                | Literal::Float(_)
                | Literal::Version(_) => 0,
            };
            *elements = elements.saturating_add(length);
        }
        Node::Segment(_) | Node::JsonLogic(_) => {}
    }
}
