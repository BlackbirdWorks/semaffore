#![no_main]

//! Fuzz target for `semaffore_rules::Query` and `JsonLogic` parsing and evaluation.

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use semaffore_rules::jsonlogic::is_json_logic;
use semaffore_rules::{EvalContext, JsonLogic, Match, NoSegments, Query};
use serde_json::{Map, Value};

const MAX_QUERY_LEN: usize = 4096;

#[derive(Arbitrary, Debug)]
struct Input {
    query: String,
    targeting_key: String,
    anonymous: bool,
    a_str: String,
    b_int: i64,
    c_bool: bool,
}

fuzz_target!(|input: Input| {
    if input.query.len() > MAX_QUERY_LEN {
        return;
    }
    let mut map = Map::new();
    map.insert("a".to_owned(), Value::String(input.a_str));
    map.insert("b".to_owned(), Value::from(input.b_int));
    map.insert("c".to_owned(), Value::Bool(input.c_bool));
    let ctx = EvalContext::new(&map, &input.targeting_key, input.anonymous);

    for parsed in [Query::parse(&input.query), Query::parse_rule(&input.query)] {
        let Ok(query) = parsed else {
            continue;
        };
        let first = query.evaluate(&ctx, &NoSegments);
        let second = query.evaluate(&ctx, &NoSegments);
        assert_eq!(first, second);
        let _ = query.matches(&ctx);
        let _ = query.subjects(&ctx);
        assert_eq!(query.segment_names().count(), query.segment_names().count());
    }

    let _ = is_json_logic(&input.query);
    if let Ok((logic, _terms)) = JsonLogic::compile(&input.query) {
        let first = logic.evaluate(&ctx, &mut |_| Ok(Match::No));
        let second = logic.evaluate(&ctx, &mut |_| Ok(Match::No));
        assert_eq!(first, second);
    }
});
