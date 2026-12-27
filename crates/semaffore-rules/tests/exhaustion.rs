//! One rule or one request cannot make the engine use time or memory out of proportion: every evaluation ends inside
//! its budget, and the budget is charged for what is done. Asserted on what the engine reports, never on time or on
//! the allocator.

use proptest::prelude::*;
use semaffore_rules::jsonlogic::{
    BYTES_PER_STEP, MAX_JSON_DEPTH, MAX_JSONLOGIC_BYTES, MAX_JSONLOGIC_NODES, MAX_PRODUCED_BYTES,
    MAX_STEPS, Usage,
};
use semaffore_rules::limits::{Limit, MAX_LIST_ELEMENTS, MAX_SEGMENT_TERMS};
use semaffore_rules::{
    EvalContext, EvalError, JsonLogic, JsonLogicError, Match, NoSegments, ParseError, Query,
};
use semaffore_testhelpers::rulecase::{compiled, jsonlogic, query};
use serde_json::{Map, Value, json};

/// The stack of a tokio worker thread, where a request is evaluated.
const STACK: usize = 2 * 1024 * 1024;

fn counted(rule: &Value, context: &Value) -> (Result<Match, EvalError>, Usage) {
    let attributes: Map<String, Value> = context.as_object().cloned().unwrap_or_default();
    let compiled = JsonLogic::compile(&rule.to_string());
    assert!(compiled.is_ok(), "the rule compiles");
    let context = EvalContext::new(&attributes, "user-1", false);
    compiled.map_or(
        (
            Err(EvalError::JsonLogic),
            Usage {
                steps: 0,
                bytes: 0,
                evaluated: 0,
                built: 0,
            },
        ),
        |(logic, _)| logic.evaluate_counted(&context, &mut |_| Ok(Match::No)),
    )
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(400))]

    #[test]
    fn a_generated_json_logic_rule_stays_in_its_budget(bytes in prop::collection::vec(any::<u8>(), 0..1500)) {
        if let Ok(case) = jsonlogic::Case::from_bytes(&bytes) {
            case.check();
        }
    }

    #[test]
    fn a_generated_query_keeps_its_promises(bytes in prop::collection::vec(any::<u8>(), 0..1500)) {
        if let Ok(case) = query::Case::from_bytes(&bytes) {
            case.check();
        }
    }

    #[test]
    fn versions_order_as_the_semver_library_does(left in "[0-3.a+-]{1,3}|[0-2]\\.[0-2]\\.[0-2](-[0-2ab.-]{1,5})?(\\+[a0.]{1,3})?", right in "[0-2]\\.[0-2]\\.[0-2](-[0-2ab.-]{1,5})?") {
        query::check_versions(&left, &right);
    }
}

/// The seeds of the structured fuzz targets hold here too, without the nightly toolchain.
#[test]
#[cfg_attr(miri, ignore = "reads a directory, which Miri isolation refuses")]
fn the_seeds_of_the_structured_targets_hold() {
    // each says whether the rule was read: of one that was not, nothing is checked
    type Check = fn(&[u8]) -> bool;
    let rows: [(&str, Check); 3] = [
        ("rule_compile", |seed| {
            // any text is a seed here, a refused one too
            compiled::check(&compiled::text(seed));
            true
        }),
        ("jsonlogic_structured", |seed| {
            let case = jsonlogic::Case::from_bytes(seed).unwrap();
            case.check();
            case.compiles()
        }),
        ("query_structured", |seed| {
            let case = query::Case::from_bytes(seed).unwrap();
            case.check();
            case.compiles()
        }),
    ];
    for (target, check) in rows {
        let corpus = format!("{}/../../fuzz/corpus/{target}", env!("CARGO_MANIFEST_DIR"));
        let mut seen = 0;
        for entry in std::fs::read_dir(corpus).unwrap() {
            let entry = entry.unwrap();
            let bytes = std::fs::read(entry.path()).unwrap();
            // a structured seed that is not read as written would go through the grammar as noise
            assert!(
                target == "rule_compile"
                    || serde_json::from_slice::<Value>(&bytes).unwrap()["rule"] != Value::Null,
                "{target}"
            );
            // the golden seeds are the rules of the golden files, those that are refused among them
            let golden = entry.file_name().to_string_lossy().starts_with("golden-");
            assert!(
                check(&bytes) || golden,
                "{target}: {:?} is not read",
                entry.file_name()
            );
            seen += 1;
        }
        assert!(seen > 0, "{target} has seeds");
    }
}

#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_shape_that_grows_ends_at_its_budget() {
    struct Row {
        name: &'static str,
        rule: Value,
        /// Steps that one more element needs at most: fewer than that are left of the budget.
        one_more: usize,
    }
    let current = json!({"var": "current"});
    let accumulator = json!({"var": "accumulator"});
    let thousand = json!(vec![1; 1000]);
    let rows = [
        Row {
            name: "map in map in map",
            rule: json!({"map": [thousand, {"map": [thousand, {"map": [thousand, {"var": ""}]}]}]}),
            one_more: 1001,
        },
        Row {
            name: "reduce that appends to a text",
            rule: json!({"reduce": [thousand, {"cat": [accumulator, "x".repeat(1000)]}, ""]}),
            one_more: 10_000,
        },
        Row {
            name: "cat that doubles a text",
            rule: json!({"reduce": [thousand, {"cat": [accumulator, accumulator]}, "x"]}),
            one_more: 75_000,
        },
        Row {
            name: "merge of what merge made",
            rule: json!({"map": [thousand, {"merge": [{"merge": [thousand, thousand]}, thousand]}]}),
            one_more: 20_000,
        },
        Row {
            name: "set of an object made by set",
            rule: json!({"map": [thousand, {"set": [
                {"set": [{"a": "x".repeat(20_000), "b": 1}, "c", current]}, "d", 1
            ]}]}),
            one_more: 5_000,
        },
        Row {
            name: "in over a long list for each element",
            rule: json!({"filter": [thousand, {"in": [0, {"var": "zeroless"}]}]}),
            one_more: 5_001,
        },
    ];
    let context = json!({"zeroless": vec![1; 5000]});
    for row in rows {
        let (result, usage) = counted(&row.rule, &context);
        assert_eq!(result, Err(EvalError::JsonLogicLimit), "{}", row.name);
        assert!(
            usage.steps <= MAX_STEPS && usage.steps + row.one_more >= MAX_STEPS,
            "{}: {usage:?}",
            row.name
        );
    }
}

/// Text that is read again for each element of a list costs steps each time: the reported steps grow by the length of the
/// text for every element.
#[test]
fn a_text_read_for_each_element_is_charged_for_each() {
    type Rule = fn(String) -> Value;
    // Miri: fewer elements, the charge for each is the same; the crate forbids unsafe code
    const ELEMENTS: usize = if cfg!(miri) { 3 } else { 50 };
    let digits = |length: usize| "1".repeat(length);
    let rows: [(&str, Rule); 5] = [
        (
            "a part of a variable name",
            |text| json!({"map": [vec![json!([1]); ELEMENTS], {"var": text}]}),
        ),
        (
            "the name of an attribute",
            |text| json!({"map": [vec![1; ELEMENTS], {"var": ["", {"var": text}]}]}),
        ),
        (
            "the bounds of a range",
            |text| json!({"map": [vec![2; ELEMENTS], {"in": [{"var": ""}, [[text, 0]]]}]}),
        ),
        (
            "the number a reduce makes of a text",
            |text| json!({"reduce": [vec![1; ELEMENTS], {"if": [true, text]}, 0]}),
        ),
        (
            "a comparison",
            |text| json!({"map": [vec![1; ELEMENTS], {"==": [1, text]}]}),
        ),
    ];
    for (name, rule) in rows {
        let steps = |length: usize| counted(&rule(digits(length)), &json!({})).1.steps;
        let more = steps(100 * BYTES_PER_STEP) - steps(BYTES_PER_STEP);
        assert_eq!(more, 99 * ELEMENTS, "{name}");
    }
}

/// A name of many parts is kept as a list of parts: each part is charged as a slot, not only as text.
#[test]
fn the_parts_of_a_computed_name_are_charged() {
    let rule = json!({"var": {"var": "name"}});
    let used = |name: String| counted(&rule, &json!({ "name": name })).1.bytes;
    assert_eq!(used("a.".repeat(1000)), used("ab".repeat(1000)) + 1000 * 32);
}

/// Every operator over a context as large and as deep as a request can bring, on the stack of a worker thread.
#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn any_operator_over_a_large_context_ends_in_its_budget() {
    let deep = (0..120).fold(json!("x"), |inner, _| json!([inner]));
    let keys: Map<String, Value> = (0..20_000).map(|n| (format!("k{n}"), json!(n))).collect();
    let contexts = [
        ("deep lists", json!({ "v": deep })),
        ("a long text", json!({ "v": "7".repeat(1 << 20) })),
        ("a long list", json!({ "v": vec![1; 1 << 19] })),
        ("many keys", json!({ "v": keys })),
    ];
    let v = json!({"var": "v"});
    let operators = [
        "==",
        "===",
        "<",
        "<=",
        "in",
        "!",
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
        "merge",
        "substr",
        "set",
        "and",
        "or",
        "if",
        "map",
        "filter",
        "reduce",
        "all",
        "some",
        "none",
        "var",
    ];
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            for (name, context) in &contexts {
                for operator in operators {
                    for rule in [
                        json!({operator: [v, v, v]}),
                        json!({operator: [v, {"cat": v}, 0]}),
                    ] {
                        let (logic, _) = JsonLogic::compile(&rule.to_string()).unwrap();
                        let (result, usage) = counted(&rule, context);
                        assert!(
                            matches!(
                                result,
                                Ok(_)
                                    | Err(EvalError::JsonLogic
                                        | EvalError::JsonLogicLimit
                                        | EvalError::JsonLogicOutputLimit)
                            ),
                            "{operator} of {name}: {result:?}"
                        );
                        jsonlogic::assert_in_budget(&logic, usage);
                    }
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

/// An operator that reads a text is charged more for a longer one.
#[test]
fn an_operator_that_reads_a_text_is_charged_by_its_length() {
    // Miri: a shorter text still costs many steps more than a short one; the crate forbids unsafe code
    const LONG: usize = if cfg!(miri) { 1 << 10 } else { 1 << 16 };
    let v = json!({"var": "v"});
    let rows = [
        ("==", json!([v, v])),
        ("<", json!([v, v])),
        ("in", json!([v, v])),
        ("+", json!([v, 1])),
        ("-", json!([v, 1])),
        ("cat", json!([v])),
        ("substr", json!([v, 1])),
    ];
    for (operator, operands) in rows {
        let rule = json!({ operator: operands });
        let steps = |length: usize| counted(&rule, &json!({ "v": "7".repeat(length) })).1.steps;
        let more = steps(LONG) - steps(BYTES_PER_STEP);
        assert!(
            more >= (LONG - BYTES_PER_STEP) / BYTES_PER_STEP,
            "{operator}: {more}"
        );
    }
}

/// The query language has no step budget: its steps are linear in the rule and in the text it reads, and no part of a rule
/// is evaluated twice. Asserted by exact counts on the largest list, the most terms and large contexts.
#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_query_takes_steps_in_proportion_to_its_rule_and_context() {
    /// Terms of the chain: close to the token limit of a query.
    const TERMS: usize = 12_000;
    let list = format!("v in [{}]", vec!["1"; MAX_LIST_ELEMENTS].join(","));
    let chain = vec![r#"v eq "n""#; TERMS].join(" or ");
    // rule, value of `v`, steps
    let rows = [
        ("the largest list", &list, json!(2), 1 + MAX_LIST_ELEMENTS),
        // the chain, and for each term its comparison and its read of the text
        (
            "the most terms",
            &chain,
            json!("x".repeat(64)),
            1 + TERMS * 2,
        ),
        (
            "the most terms, 100 times the text",
            &chain,
            json!("x".repeat(6_400)),
            1 + TERMS * 101,
        ),
        (
            "a large context",
            &r#"v eq "n" or v co "n""#.to_owned(),
            json!("x".repeat(8 << 20)),
            1 + 2 * (1 + (8 << 20) / 64),
        ),
    ];
    for (name, rule, value, want) in rows {
        let parsed = Query::parse(rule).unwrap();
        let attributes: Map<String, Value> = std::iter::once(("v".to_owned(), value)).collect();
        let context = EvalContext::new(&attributes, "user-1", false);
        let (result, steps) = parsed.evaluate_counted(&context, &NoSegments);
        assert_eq!((result, steps), (Ok(Match::No), want), "{name}");
        assert!(
            steps <= query::step_bound(&parsed, query::context_text(&attributes, "user-1")),
            "{name}"
        );
    }
}

/// A rule at the nesting limit, on the stack of a worker thread, and one level past it, which is refused.
#[test]
fn a_rule_at_the_nesting_limit_needs_no_large_stack() {
    type Wrap = fn(Value) -> Value;
    let rows: [(&str, Wrap); 3] = [
        ("map in map", |inner| json!({"map": [[1], inner]})),
        ("some in some", |inner| json!({"some": [[1], inner]})),
        ("default in default", |inner| json!({"var": ["zz", inner]})),
    ];
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            // each wrap is an object and a list: 2 levels beside those of the comparison inside
            let wraps = (MAX_JSON_DEPTH - 2) / 2;
            for (name, wrap) in rows {
                let nest = |core: Value| (0..wraps).fold(core, |inner, _| wrap(inner));
                let at = nest(json!({"==": [1, 1]}));
                assert_eq!(json_depth(&at), MAX_JSON_DEPTH, "{name}");
                assert_eq!(counted(&at, &json!({})).0, Ok(Match::Yes), "{name}");
                let over = nest(json!({"==": [[1], 1]}));
                assert_eq!(json_depth(&over), MAX_JSON_DEPTH + 1, "{name}");
                assert!(
                    matches!(
                        JsonLogic::compile(&over.to_string()),
                        Err(JsonLogicError::Limit(error)) if error.limit == Limit::Nesting
                    ),
                    "{name}"
                );
            }
        })
        .unwrap()
        .join()
        .unwrap();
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

/// Each limit of a JSON Logic document and the segment terms of a query: accepted at the limit, refused one past it by the
/// error that names it.
#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn each_limit_of_a_rule_is_met_and_refused_one_past_it() {
    type Rule = fn(usize) -> String;
    type Refused = fn(&ParseError, usize) -> bool;
    fn limit(error: &ParseError, limit: Limit, value: usize) -> bool {
        matches!(error, ParseError::JsonLogic(JsonLogicError::Limit(l)) if l.limit == limit && l.value == value)
    }
    let rows: [(&str, usize, Rule, Refused); 4] = [
        (
            "bytes of a JSON Logic rule",
            MAX_JSONLOGIC_BYTES,
            |n| format!(r#"{{"!":["{}"]}}"#, "x".repeat(n - r#"{"!":[""]}"#.len())),
            |error, value| limit(error, Limit::Bytes, value),
        ),
        (
            "nodes of a JSON Logic rule",
            MAX_JSONLOGIC_NODES,
            |n| format!(r#"{{"and":[{}]}}"#, vec!["1"; n - 1].join(",")),
            |error, value| limit(error, Limit::Tokens, value),
        ),
        (
            "segment terms of a JSON Logic rule",
            MAX_SEGMENT_TERMS,
            |n| {
                let terms: Vec<String> = (0..n)
                    .map(|i| format!(r#"{{"inSegment":[{{"var":"key"}},"s{i}"]}}"#))
                    .collect();
                format!(r#"{{"and":[{}]}}"#, terms.join(","))
            },
            |error, _| matches!(error, ParseError::JsonLogic(JsonLogicError::Segment { .. })),
        ),
        (
            "segment terms of a query",
            MAX_SEGMENT_TERMS,
            |n| {
                let terms: Vec<String> = (0..n)
                    .map(|i| format!(r#"key in segment("s{i}")"#))
                    .collect();
                terms.join(" or ")
            },
            |error, _| matches!(error, ParseError::Segment { .. }),
        ),
    ];
    for (name, max, rule, refused) in rows {
        assert_eq!(
            Query::parse(&rule(max)).map(|_| ()),
            Ok(()),
            "{name}: at the limit"
        );
        let error = Query::parse(&rule(max + 1)).map(|_| ()).unwrap_err();
        assert!(refused(&error, max + 1), "{name}: one past it: {error:?}");
    }
}

/// A value larger than the output bound, asked for at once from a large context, is refused with an error of its own,
/// before it is built; one under the bound runs out of steps instead.
#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_value_over_the_output_bound_has_its_own_error() {
    let set = json!({"set": [{"var": "obj"}, "k", 1]});
    let rows = [
        ("under the bound", 1 << 18, EvalError::JsonLogicLimit),
        ("over the bound", 1 << 20, EvalError::JsonLogicOutputLimit),
    ];
    for (name, length, want) in rows {
        let context = json!({"obj": {"list": vec![1; length]}});
        let (result, usage) = counted(&set, &context);
        assert_eq!(result, Err(want), "{name}: {usage:?}");
        assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{name}: {usage:?}");
    }
}

/// The padded inputs of `rule_compile`: at a byte limit and one past it, for both forms of a rule.
#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_rule_at_a_byte_limit_is_accepted_and_one_past_it_refused() {
    let rows: [(&str, u8, &str, bool); 4] = [
        ("JSON Logic at its limit", 0, r#"{"!":[1]}"#, true),
        ("JSON Logic one past", 1, r#"{"!":[1]}"#, false),
        ("query at its limit", 2, "a eq 1", true),
        ("query one past", 3, "a eq 1", false),
    ];
    for (name, choice, rule, accepted) in rows {
        let mut data = vec![0xFF, choice];
        data.extend_from_slice(rule.as_bytes());
        let text = compiled::text(&data);
        assert_eq!(Query::parse(&text).is_ok(), accepted, "{name}");
        compiled::check(&text);
    }
}
