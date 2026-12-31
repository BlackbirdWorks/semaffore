//! `Query::parse` and `Query::matches` over rules written as JSON Logic.

use rstest::rstest;
use semaffore_rules::jsonlogic::MAX_JSONLOGIC_BYTES;
use semaffore_rules::{EvalContext, EvalError, JsonLogicError, ParseError, Query};
use serde_json::{Map, Value, json};

const BIG_ELEMENTS: usize = 15_000;

/// `"ok"`, `"invalid"`, the name of the limit that was hit, or the text of any other error.
fn parse_outcome(query: &str) -> String {
    match Query::parse(query) {
        Ok(_) => "ok".to_owned(),
        Err(ParseError::JsonLogic(JsonLogicError::Invalid)) => "invalid".to_owned(),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(error))) => error.limit.name().to_owned(),
        Err(error) => error.to_string(),
    }
}

/// `levels` of `!`, each one level of the JSON text.
fn nots(levels: usize) -> String {
    format!("{}1{}", r#"{"!":"#.repeat(levels), "}".repeat(levels))
}

/// An `in` over `levels` nested lists.
fn lists(levels: usize) -> String {
    format!(
        "{{\"in\":[1,{}1{}]}}",
        "[".repeat(levels),
        "]".repeat(levels)
    )
}

fn listed_nots(levels: usize) -> String {
    format!("{}1{}", r#"{"!":["#.repeat(levels), "]}".repeat(levels))
}

// under Miri the deepest document is 1,000 levels: past every depth limit, without megabytes to read
const DEEPEST: usize = if cfg!(miri) { 1000 } else { 100_000 };

const LONG_DOCUMENT: usize = if cfg!(miri) { 10_001 } else { 200_000 };

fn attributes(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

fn many(item: &str, count: usize) -> String {
    vec![item; count].join(",")
}

/// A query of `count` segment terms, each with a name of its own.
fn many_terms(count: usize) -> String {
    let terms: Vec<String> = (0..count)
        .map(|i| in_seg("targetingKey", &format!("s{i:02}")))
        .collect();
    format!(r#"{{"or":[{}]}}"#, terms.join(","))
}

fn in_seg(attr: &str, name: &str) -> String {
    format!(r#"{{"inSegment":[{{"var":"{attr}"}},"{name}"]}}"#)
}

/// `all` over a long list, `count` times over.
fn all_of_a_long_list(count: usize) -> String {
    let big = vec!["1"; BIG_ELEMENTS].join(",");
    let all = format!(r#"{{"all":[[{big}],{{">":[{{"var":""}},0]}}]}}"#);
    if count == 1 {
        all
    } else {
        format!(r#"{{"and":[{}]}}"#, vec![all; count].join(","))
    }
}

// 2^53 + 1 is not a float: the Go context holds float64, so both sides read 2^53
#[rstest]
#[case::numbers_are_floats_the_float(r#"{"==":[{"var":"n"},9007199254740992]}"#.to_owned(), Ok(true))]
#[case::numbers_are_floats(r#"{"==":[{"var":"n"},9007199254740993]}"#.to_owned(), Ok(true))]
// the library parses every value of a var before the lookup (`getVar`: `parseValues`): a substr of one operand fails
#[case::a_trailing_var_operand_is_evaluated_before_the_lookup(
    r#"{"var":["x",{"substr":["a"]},0]}"#.to_owned(),
    Err(EvalError::JsonLogic)
)]
#[case::a_trailing_var_operand_of_null(r#"{"var":["x",null,0]}"#.to_owned(), Ok(true))]
// the Go library has no limit: 100 000 steps of array operators per evaluation here
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
#[case::within_the_steps(all_of_a_long_list(1), Ok(true))]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
#[case::past_the_steps(all_of_a_long_list(2), Err(EvalError::JsonLogicLimit))]
// a text that doubles on every step stops at the byte cap
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
#[case::a_text_that_doubles(
    r#"{"reduce":[[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25],
        {"cat":[{"var":"accumulator"},{"var":"accumulator"}]},"x"]}"#
        .to_owned(),
    Err(EvalError::JsonLogicLimit)
)]
fn matches(#[case] query: String, #[case] want: Result<bool, EvalError>) {
    let attrs = attributes(&json!({"n": 9_007_199_254_740_993_i64, "x": 1}));
    let ctx = EvalContext::new(&attrs, "k", false);
    assert_eq!(Query::parse(&query).unwrap().matches(&ctx), want);
}

#[rstest]
#[case::empty_object_validatejsonlogic("{}".to_owned(), "invalid")]
#[case::null_validatejsonlogic("null".to_owned(), "invalid")]
#[case::unknown_operator_isoperator(r#"{"nope":[1]}"#.to_owned(), "invalid")]
#[case::unknown_operator_in_a_list(r#"{"and":[{"nope":1}]}"#.to_owned(), "invalid")]
#[case::validatejsonlogic_not_of_null(r#"{"!":null}"#.to_owned(), "invalid")]
#[case::validatejsonlogic_not_not_of_null(r#"{"!!":null}"#.to_owned(), "invalid")]
#[case::validatejsonlogic_abs_of_null(r#"{"abs":null}"#.to_owned(), "invalid")]
// ValidateJsonLogic: a null inside a list is skipped, a var with a null name is a var, several keys are data
#[case::a_null_inside_a_list(r#"{"!":[null]}"#.to_owned(), "ok")]
#[case::nulls_compared(r#"{"==":[null,null]}"#.to_owned(), "ok")]
#[case::a_null_branch(r#"{"if":[{"var":"a"},1,null]}"#.to_owned(), "ok")]
#[case::a_var_with_a_null_name(r#"{"var":null}"#.to_owned(), "ok")]
#[case::several_keys_are_data(r#"{"and":[true,{"var":"a"}],"x":null}"#.to_owned(), "ok")]
// kept written out, longer than the text
#[case::a_name_that_is_a_number_is_still_a_rule(r#"{"var":1e300}"#.to_owned(), "ok")]
// one limit, measured on the JSON text: 64 levels load, 65 do not (the JSON reader's own limit is 128)
#[case::objects_at_the_nesting_limit(nots(64), "ok")]
#[case::objects_past_it(nots(65), "nesting depth")]
#[case::lists_at_the_nesting_limit(lists(62), "ok")]
#[case::lists_past_it(lists(63), "nesting depth")]
// the reader stops at 128 on its own; the answer is the nesting limit, not a syntax error
#[case::a_document_past_the_reader_limit_says_so(nots(129), "nesting depth")]
// it is refused, and never overflows
#[case::the_deepest_hostile_document(listed_nots(DEEPEST), "nesting depth")]
// each level of `{"!":[` is two levels of the text
#[case::ten_hostile_levels(listed_nots(10), "ok")]
#[case::sixty_hostile_levels(listed_nots(60), "nesting depth")]
#[case::a_hundred_hostile_levels(listed_nots(100), "nesting depth")]
#[case::a_hundred_and_twenty_hostile_levels(listed_nots(120), "nesting depth")]
#[case::a_thousand_hostile_levels(listed_nots(1000), "nesting depth")]
#[case::a_hundred_levels_of_objects(nots(100), "nesting depth")]
#[case::a_long_document(format!(r#"{{"and":[{}]}}"#, many("true", LONG_DOCUMENT)), "number of tokens")]
#[case::a_text_over_the_document_limit_is_refused_before_it_is_read(
    format!("{{{}", "x".repeat(MAX_JSONLOGIC_BYTES)),
    "length in bytes"
)]
// semaphore's `TestSegmentJSONLogicOperators` and its limit of terms
#[case::testsegmentruleevaluatedwithoutvalidation_inside_an_iterator(
format!(r#"{{"some":[[1],{x}]}}"#, x = in_seg("k", "a")),
r#"invalid segment() term at $: inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside the operation "some""#
)]
#[case::compile_one_operand(
r#"{"inSegment":[{"var":"a"}]}"#.to_owned(),
r#"invalid segment() term at $.inSegment: want two operands: [{"var": "attribute"}, "segment-name"]"#
)]
#[case::compile_a_name_that_is_not_valid(
r#"{"inSegment":[{"var":"a"},"Bad Name"]}"#.to_owned(),
r#"invalid segment() term at $.inSegment[1]: invalid segment name "Bad Name": use 1 to 64 characters of a-z, 0-9, _ and -"#
)]
#[case::compile_the_attribute_is_not_a_var(
r#"{"inSegment":["a","b"]}"#.to_owned(),
r#"invalid segment() term at $.inSegment[0]: the attribute must be {"var": "name"}"#
)]
#[case::compile_not_in_a_leaf(
format!(r#"{{"and":[{{"==":[1,{x}]}}]}}"#, x = in_seg("k", "a")),
r#"invalid segment() term at $.and[0]: inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside the operation "==""#
)]
#[case::as_many_segment_terms_as_the_limit_are_taken(many_terms(32), "ok")]
#[case::testsegmentrulewithtoomanyterms(
    many_terms(33),
    "invalid segment() term at $.or[32].inSegment: at most 32 segment terms in a query"
)]
fn parse(#[case] query: String, #[case] want: &str) {
    assert_eq!(parse_outcome(&query), want);
}
