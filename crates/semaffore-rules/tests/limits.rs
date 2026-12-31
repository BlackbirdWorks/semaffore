//! One rule or one request cannot make the engine use time or memory out of proportion: every evaluation ends inside
//! its budget, and the budget is charged for what is done. Asserted on what the engine reports, never on time or on
//! the allocator.

use proptest::prelude::{any, prop, proptest};
use rstest::rstest;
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

/// The seeds of the structured fuzz targets hold here too, without the nightly toolchain: one case per corpus file,
/// embedded when the test is built.
#[rstest]
#[cfg_attr(miri, ignore = "thousands of seeds, too slow under Miri")]
fn the_seeds_of_the_rule_compile_target_hold(
    #[files("../../fuzz/corpus/rule_compile/*")]
    #[mode = bytes]
    seed: &[u8],
) {
    // any text is a seed here, a refused one too
    compiled::check(&compiled::text(seed));
}

// A structured seed that is not read as written would go through the grammar as noise. The golden seeds are the rules
// of the golden files, those that are refused among them: of one that was not read, nothing is checked.
#[rstest]
#[cfg_attr(miri, ignore = "thousands of seeds, too slow under Miri")]
fn the_written_seeds_of_jsonlogic_structured_hold(
    #[files("../../fuzz/corpus/jsonlogic_structured/*")]
    #[exclude("/golden-")]
    #[mode = bytes]
    seed: &[u8],
) {
    let document: Value = serde_json::from_slice(seed).unwrap();
    assert_ne!(document["rule"], Value::Null);
    let case = jsonlogic::Case::from_bytes(seed).unwrap();
    case.check();
    assert!(case.compiles(), "the seed is not read");
}

#[rstest]
#[cfg_attr(miri, ignore = "thousands of seeds, too slow under Miri")]
fn the_golden_seeds_of_jsonlogic_structured_hold(
    #[files("../../fuzz/corpus/jsonlogic_structured/golden-*")]
    #[mode = bytes]
    seed: &[u8],
) {
    let document: Value = serde_json::from_slice(seed).unwrap();
    assert_ne!(document["rule"], Value::Null);
    let case = jsonlogic::Case::from_bytes(seed).unwrap();
    case.check();
    let _compiled = case.compiles();
}

#[rstest]
#[cfg_attr(miri, ignore = "thousands of seeds, too slow under Miri")]
fn the_written_seeds_of_query_structured_hold(
    #[files("../../fuzz/corpus/query_structured/*")]
    #[exclude("/golden-")]
    #[mode = bytes]
    seed: &[u8],
) {
    let document: Value = serde_json::from_slice(seed).unwrap();
    assert_ne!(document["rule"], Value::Null);
    let case = query::Case::from_bytes(seed).unwrap();
    case.check();
    assert!(case.compiles(), "the seed is not read");
}

#[rstest]
#[cfg_attr(miri, ignore = "thousands of seeds, too slow under Miri")]
fn the_golden_seeds_of_query_structured_hold(
    #[files("../../fuzz/corpus/query_structured/golden-*")]
    #[mode = bytes]
    seed: &[u8],
) {
    let document: Value = serde_json::from_slice(seed).unwrap();
    assert_ne!(document["rule"], Value::Null);
    let case = query::Case::from_bytes(seed).unwrap();
    case.check();
    let _compiled = case.compiles();
}

fn current() -> Value {
    json!({"var": "current"})
}

fn accumulator() -> Value {
    json!({"var": "accumulator"})
}

fn thousand() -> Value {
    json!(vec![1; 1000])
}

// `one_more`: steps that one more element needs at most, fewer than that are left of the budget
#[rstest]
#[case::map_in_map_in_map(json!({"map": [thousand(), {"map": [thousand(), {"map": [thousand(), {"var": ""}]}]}]}), 1001)]
#[case::reduce_that_appends_to_a_text(json!({"reduce": [thousand(), {"cat": [accumulator(), "x".repeat(1000)]}, ""]}), 10_000)]
#[case::cat_that_doubles_a_text(json!({"reduce": [thousand(), {"cat": [accumulator(), accumulator()]}, "x"]}), 75_000)]
#[case::merge_of_what_merge_made(json!({"map": [thousand(), {"merge": [{"merge": [thousand(), thousand()]}, thousand()]}]}), 20_000)]
#[case::set_of_an_object_made_by_set(json!({"map": [thousand(), {"set": [
                {"set": [{"a": "x".repeat(20_000), "b": 1}, "c", current()]}, "d", 1
            ]}]}), 5_000)]
#[case::in_over_a_long_list_for_each_element(json!({"filter": [thousand(), {"in": [0, {"var": "zeroless"}]}]}), 5_001)]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_shape_that_grows_ends_at_its_budget(#[case] rule: Value, #[case] one_more: usize) {
    let context = json!({"zeroless": vec![1; 5000]});
    let (result, usage) = counted(&rule, &context);
    assert_eq!(result, Err(EvalError::JsonLogicLimit));
    assert!(
        usage.steps <= MAX_STEPS && usage.steps.saturating_add(one_more) >= MAX_STEPS,
        "{usage:?}"
    );
}

// Miri: fewer elements, the charge for each is the same; the crate forbids unsafe code
const ELEMENTS: usize = if cfg!(miri) { 3 } else { 50 };
const MORE_STEPS: usize = 99 * ELEMENTS;

/// Text that is read again for each element of a list costs steps each time: the reported steps grow by the length of the
/// text for every element.
#[rstest]
#[case::a_part_of_a_variable_name(|text| json!({"map": [vec![json!([1]); ELEMENTS], {"var": text}]}))]
#[case::the_name_of_an_attribute(
    |text| json!({"map": [vec![1; ELEMENTS], {"var": ["", {"var": text}]}]})
)]
#[case::the_bounds_of_a_range(
    |text| json!({"map": [vec![2; ELEMENTS], {"in": [{"var": ""}, [[text, 0]]]}]})
)]
#[case::the_number_a_reduce_makes_of_a_text(
    |text| json!({"reduce": [vec![1; ELEMENTS], {"if": [true, text]}, 0]})
)]
#[case::a_comparison(|text| json!({"map": [vec![1; ELEMENTS], {"==": [1, text]}]}))]
fn a_text_read_for_each_element_is_charged_for_each(#[case] rule: fn(String) -> Value) {
    let steps = |length: usize| counted(&rule("1".repeat(length)), &json!({})).1.steps;
    let more = steps(BYTES_PER_STEP.saturating_mul(100)).saturating_sub(steps(BYTES_PER_STEP));
    assert_eq!(more, MORE_STEPS);
}

/// A name of many parts is kept as a list of parts: each part is charged as a slot, not only as text.
#[rstest]
fn the_parts_of_a_computed_name_are_charged() {
    let rule = json!({"var": {"var": "name"}});
    let used = |name: String| counted(&rule, &json!({ "name": name })).1.bytes;
    assert_eq!(
        used("a.".repeat(1000)),
        used("ab".repeat(1000)).saturating_add(1000_usize.saturating_mul(32))
    );
}

/// Every operator over a context as large and as deep as a request can bring, on the stack of a worker thread.
#[rstest]
#[case::deep_lists(|| json!({ "v": (0..120).fold(json!("x"), |inner, _| json!([inner])) }))]
#[case::a_long_text(|| json!({ "v": "7".repeat(1 << 20) }))]
#[case::a_long_list(|| json!({ "v": vec![1; 1 << 19] }))]
#[case::many_keys(|| {
    let keys: Map<String, Value> = (0..20_000).map(|n| (format!("k{n}"), json!(n))).collect();
    json!({ "v": keys })
})]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn any_operator_over_a_large_context_ends_in_its_budget(#[case] context: fn() -> Value) {
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            let context = context();
            let v = json!({"var": "v"});
            for operator in [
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
            ] {
                for rule in [
                    json!({operator: [v, v, v]}),
                    json!({operator: [v, {"cat": v}, 0]}),
                ] {
                    let (logic, _) = JsonLogic::compile(&rule.to_string()).unwrap();
                    let (result, usage) = counted(&rule, &context);
                    assert!(
                        matches!(
                            result,
                            Ok(_)
                                | Err(EvalError::JsonLogic
                                    | EvalError::JsonLogicLimit
                                    | EvalError::JsonLogicOutputLimit)
                        ),
                        "{rule}: {result:?}"
                    );
                    jsonlogic::assert_in_budget(&logic, usage);
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

// Miri: a shorter text still costs many steps more than a short one; the crate forbids unsafe code
const LONG: usize = if cfg!(miri) { 1 << 10 } else { 1 << 16 };
const LEAST_MORE_STEPS: usize = (LONG - BYTES_PER_STEP) / BYTES_PER_STEP;

/// An operator that reads a text is charged more for a longer one.
#[rstest]
#[case::equal("==", json!([{"var": "v"}, {"var": "v"}]))]
#[case::less("<", json!([{"var": "v"}, {"var": "v"}]))]
#[case::within("in", json!([{"var": "v"}, {"var": "v"}]))]
#[case::plus("+", json!([{"var": "v"}, 1]))]
#[case::minus("-", json!([{"var": "v"}, 1]))]
#[case::cat("cat", json!([{"var": "v"}]))]
#[case::substr("substr", json!([{"var": "v"}, 1]))]
fn an_operator_that_reads_a_text_is_charged_by_its_length(
    #[case] operator: &str,
    #[case] operands: Value,
) {
    let rule = json!({ operator: operands });
    let steps = |length: usize| counted(&rule, &json!({ "v": "7".repeat(length) })).1.steps;
    let more = steps(LONG).saturating_sub(steps(BYTES_PER_STEP));
    assert!(more >= LEAST_MORE_STEPS, "{more}");
}

/// Terms of the chain: close to the token limit of a query.
const TERMS: usize = 12_000;
const LIST_STEPS: usize = 1 + MAX_LIST_ELEMENTS;
const CHAIN_STEPS: usize = 1 + TERMS * 2;
const CHAIN_LONG_STEPS: usize = 1 + TERMS * 101;
const CONTEXT_STEPS: usize = 1 + 2 * (1 + (8 << 20) / 64);

fn chain() -> String {
    vec![r#"v eq "n""#; TERMS].join(" or ")
}

/// The query language has no step budget: its steps are linear in the rule and in the text it reads, and no part of a rule
/// is evaluated twice. Asserted by exact counts on the largest list, the most terms and large contexts.
#[rstest]
#[case::the_largest_list(
    || format!("v in [{}]", vec!["1"; MAX_LIST_ELEMENTS].join(",")),
    || json!(2),
    LIST_STEPS
)]
// the chain, and for each term its comparison and its read of the text
#[case::the_most_terms(chain, || json!("x".repeat(64)), CHAIN_STEPS)]
#[case::the_most_terms_100_times_the_text(chain, || json!("x".repeat(6_400)), CHAIN_LONG_STEPS)]
#[case::a_large_context(
    || r#"v eq "n" or v co "n""#.to_owned(),
    || json!("x".repeat(8 << 20)),
    CONTEXT_STEPS
)]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_query_takes_steps_in_proportion_to_its_rule_and_context(
    #[case] rule: fn() -> String,
    #[case] value: fn() -> Value,
    #[case] want: usize,
) {
    let parsed = Query::parse(&rule()).unwrap();
    let attributes: Map<String, Value> = std::iter::once(("v".to_owned(), value())).collect();
    let context = EvalContext::new(&attributes, "user-1", false);
    let (result, steps) = parsed.evaluate_counted(&context, &NoSegments);
    assert_eq!((result, steps), (Ok(Match::No), want));
    assert!(steps <= query::step_bound(&parsed, query::context_text(&attributes, "user-1")));
}

// each wrap is an object and a list: 2 levels beside those of the comparison inside
const WRAPS: usize = (MAX_JSON_DEPTH - 2) / 2;
const OVER_JSON_DEPTH: usize = MAX_JSON_DEPTH + 1;

/// A rule at the nesting limit, on the stack of a worker thread, and one level past it, which is refused.
#[rstest]
#[case::map_in_map(|inner| json!({"map": [[1], inner]}))]
#[case::some_in_some(|inner| json!({"some": [[1], inner]}))]
#[case::default_in_default(|inner| json!({"var": ["zz", inner]}))]
fn a_rule_at_the_nesting_limit_needs_no_large_stack(#[case] wrap: fn(Value) -> Value) {
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            let nest = |core: Value| (0..WRAPS).fold(core, |inner, _| wrap(inner));
            let at = nest(json!({"==": [1, 1]}));
            assert_eq!(json_depth(&at), MAX_JSON_DEPTH);
            assert_eq!(counted(&at, &json!({})).0, Ok(Match::Yes));
            let over = nest(json!({"==": [[1], 1]}));
            assert_eq!(json_depth(&over), OVER_JSON_DEPTH);
            assert!(matches!(
                JsonLogic::compile(&over.to_string()),
                Err(JsonLogicError::Limit(error)) if error.limit == Limit::Nesting
            ));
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

fn limit_error(error: &ParseError, limit: Limit, value: usize) -> bool {
    matches!(error, ParseError::JsonLogic(JsonLogicError::Limit(l)) if l.limit == limit && l.value == value)
}

/// Each limit of a JSON Logic document and the segment terms of a query: accepted at the limit, refused one past it by the
/// error that names it.
#[rstest]
#[case::bytes_of_a_json_logic_rule(
    MAX_JSONLOGIC_BYTES,
    |n: usize| format!(r#"{{"!":["{}"]}}"#, "x".repeat(n.saturating_sub(r#"{"!":[""]}"#.len()))),
    |error: &ParseError, value| limit_error(error, Limit::Bytes, value)
)]
#[case::nodes_of_a_json_logic_rule(
    MAX_JSONLOGIC_NODES,
    |n: usize| format!(r#"{{"and":[{}]}}"#, vec!["1"; n.saturating_sub(1)].join(",")),
    |error: &ParseError, value| limit_error(error, Limit::Tokens, value)
)]
#[case::segment_terms_of_a_json_logic_rule(
    MAX_SEGMENT_TERMS,
    |n| {
        let terms: Vec<String> = (0..n)
            .map(|i| format!(r#"{{"inSegment":[{{"var":"key"}},"s{i}"]}}"#))
            .collect();
        format!(r#"{{"and":[{}]}}"#, terms.join(","))
    },
    |error: &ParseError, _| matches!(error, ParseError::JsonLogic(JsonLogicError::Segment { .. }))
)]
#[case::segment_terms_of_a_query(
    MAX_SEGMENT_TERMS,
    |n| {
        let terms: Vec<String> = (0..n)
            .map(|i| format!(r#"key in segment("s{i}")"#))
            .collect();
        terms.join(" or ")
    },
    |error: &ParseError, _| matches!(error, ParseError::Segment { .. })
)]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn each_limit_of_a_rule_is_met_and_refused_one_past_it(
    #[case] max: usize,
    #[case] rule: fn(usize) -> String,
    #[case] refused: fn(&ParseError, usize) -> bool,
) {
    assert_eq!(Query::parse(&rule(max)).map(|_| ()), Ok(()), "at the limit");
    let past = max.saturating_add(1);
    let error = Query::parse(&rule(past)).map(|_| ()).unwrap_err();
    assert!(refused(&error, past), "one past it: {error:?}");
}

/// A value larger than the output bound, asked for at once from a large context, is refused with an error of its own,
/// before it is built; one under the bound runs out of steps instead.
#[rstest]
#[case::under_the_bound(1 << 18, EvalError::JsonLogicLimit)]
#[case::over_the_bound(1 << 20, EvalError::JsonLogicOutputLimit)]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_value_over_the_output_bound_has_its_own_error(#[case] length: usize, #[case] want: EvalError) {
    let set = json!({"set": [{"var": "obj"}, "k", 1]});
    let context = json!({"obj": {"list": vec![1; length]}});
    let (result, usage) = counted(&set, &context);
    assert_eq!(result, Err(want), "{usage:?}");
    assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{usage:?}");
}

/// The padded inputs of `rule_compile`: at a byte limit and one past it, for both forms of a rule.
#[rstest]
#[case::json_logic_at_its_limit(0, r#"{"!":[1]}"#, true)]
#[case::json_logic_one_past(1, r#"{"!":[1]}"#, false)]
#[case::query_at_its_limit(2, "a eq 1", true)]
#[case::query_one_past(3, "a eq 1", false)]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_rule_at_a_byte_limit_is_accepted_and_one_past_it_refused(
    #[case] choice: u8,
    #[case] rule: &str,
    #[case] accepted: bool,
) {
    let mut data = vec![0xFF, choice];
    data.extend_from_slice(rule.as_bytes());
    let text = compiled::text(&data);
    assert_eq!(Query::parse(&text).is_ok(), accepted);
    compiled::check(&text);
}

#[rstest]
#[case::bytes(Limit::Bytes, "length in bytes")]
#[case::nesting(Limit::Nesting, "nesting depth")]
#[case::path(Limit::Path, "attribute path depth")]
#[case::elements(Limit::Elements, "number of list elements")]
#[case::tokens(Limit::Tokens, "number of tokens")]
#[case::weight(Limit::Weight, "compiled size")]
fn name(#[case] limit: Limit, #[case] want: &str) {
    assert_eq!(limit.name(), want);
}
