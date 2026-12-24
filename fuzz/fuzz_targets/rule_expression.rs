#![no_main]

//! Fuzz target for `semaffore_rules::Query` and `JsonLogic` parsing and evaluation.

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use semaffore_rules::jsonlogic::{MAX_JSONLOGIC_NODES, MAX_STEPS, is_json_logic};
use semaffore_rules::limits::MAX_QUERY_BYTES;
use semaffore_rules::{EvalContext, JsonLogic, Match, NoSegments, Node, Query};
use semaffore_testhelpers::rulecase::query::{context_text, step_bound};
use serde_json::{Map, Value};

/// What the rule runs against. The rule itself is not part of it: it is the text before the first NUL of the input, so a
/// seed file holds a rule as written and reaches the parsers unchanged.
#[derive(Arbitrary, Debug)]
struct Input {
    targeting_key: String,
    anonymous: bool,
    a_str: String,
    b_int: i64,
    c_bool: bool,
    d_float: f64,
}

fuzz_target!(|data: &[u8]| {
    let mut parts = data.splitn(2, |byte| *byte == 0);
    let text = String::from_utf8_lossy(parts.next().unwrap_or_default());
    let text = text.as_ref();
    if text.len() > MAX_QUERY_BYTES {
        return;
    }
    let mut rest = Unstructured::new(parts.next().unwrap_or_default());
    let Ok(input) = Input::arbitrary(&mut rest) else {
        return;
    };
    let mut map = Map::new();
    map.insert("a".to_owned(), Value::String(input.a_str));
    map.insert("b".to_owned(), Value::from(input.b_int));
    map.insert("c".to_owned(), Value::Bool(input.c_bool));
    // a float that is not finite has no JSON form and becomes null
    map.insert("d".to_owned(), Value::from(input.d_float));
    let ctx = EvalContext::new(&map, &input.targeting_key, input.anonymous);

    for parsed in [Query::parse(text), Query::parse_rule(text)] {
        let Ok(query) = parsed else {
            continue;
        };
        let first = query.evaluate_counted(&ctx, &NoSegments);
        assert_eq!(first, query.evaluate_counted(&ctx, &NoSegments));
        // the query language has no step limit: every node, list element and read of a text once
        assert!(first.1 <= step_bound(&query, context_text(&map, &input.targeting_key)));
        if let Node::JsonLogic(logic) = &query.root {
            assert!(logic.nodes() <= MAX_JSONLOGIC_NODES);
        }
        let _ = query.matches(&ctx);
        let _ = query.subjects(&ctx);
    }

    let _ = is_json_logic(text);
    if let Ok((logic, terms)) = JsonLogic::compile(text) {
        assert!(logic.nodes() <= MAX_JSONLOGIC_NODES);
        let run = || {
            logic.evaluate_counted(&ctx, &mut |index| {
                assert!(index < terms.len(), "a term nobody named");
                Ok(Match::No)
            })
        };
        let (result, usage) = run();
        assert_eq!(run(), (result, usage));
        assert!(usage.steps <= MAX_STEPS);
    }
});
