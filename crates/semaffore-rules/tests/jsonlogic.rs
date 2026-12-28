//! JSON Logic queries. Each row names the Go function or test it was read from: the library
//! `diegoholiveira/jsonlogic` v3.12.2 (functions `equals`, `less`, `hardEquals`, `lookupVar`, `_in`, `negative`, ...),
//! semaphore's `flagdef` tests (`TestJSONLogicArithmeticOnMissingOperands`, `TestSegmentLookupsFollowTheOrderOfTheOperands`,
//! `TestSegmentJSONLogicOperators`, `TestSegmentRuleWithTooManyTerms`) and `isJSONLogicTruthy`.

use std::cell::RefCell;
use std::collections::BTreeSet;

use rstest::rstest;
use semaffore_rules::jsonlogic::{
    MAX_JSONLOGIC_BYTES, MAX_JSONLOGIC_NODES, MAX_PRODUCED_BYTES, MAX_STEPS, MAX_WEIGHT_PER_BYTE,
    Usage, WEIGHT_SLACK,
};
use semaffore_rules::{
    EvalContext, EvalError, JsonLogic, JsonLogicError, Limit, Match, ParseError, Query,
    SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus,
};
use serde_json::{Map, Value, json};

fn attributes(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

/// Parse and apply; the error is the text.
fn run(query: &str, attrs: &Value, key: &str) -> Result<bool, String> {
    let parsed = Query::parse(query).map_err(|e| e.to_string())?;
    let attrs = attributes(attrs);
    parsed
        .matches(&EvalContext::new(&attrs, key, false))
        .map_err(|e| e.to_string())
}

const ERR: &str = "jsonlogic: the rule cannot be applied to the context";

#[test]
fn operators_follow_the_library() {
    let rows: Vec<Value> = serde_json::from_str(include_str!("jsonlogic_rows.json")).unwrap();
    let mut failures = Vec::new();
    for row in &rows {
        let name = row["name"].as_str().unwrap_or_default();
        let query = row["query"].as_str().unwrap_or_default();
        let got = run(query, &row["context"], "user");
        let want = row["want"]
            .as_bool()
            .map_or_else(|| Err(ERR.to_owned()), Ok);
        if got != want {
            failures.push(format!("{name}: {query} want {want:?} got {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// 2^53 + 1 is not a float: the Go context holds float64, so both sides read 2^53
#[rstest]
#[case::the_float(r#"{"==":[{"var":"n"},9007199254740992]}"#)]
#[case::one_past_it(r#"{"==":[{"var":"n"},9007199254740993]}"#)]
fn numbers_are_floats(#[case] query: &str) {
    let attrs = json!({"n": 9_007_199_254_740_993_i64});
    assert_eq!(run(query, &attrs, "k"), Ok(true));
}

// evalcore.IsJSONObject: an object, or null, after JSON blanks; anything else is the query language
#[rstest]
#[case::an_object_after_blanks(" \n{\"var\":\"a\"}", true)]
#[case::null("null", true)]
#[case::the_query_language("a eq 1", false)]
#[case::an_unfinished_object("{\"var\":", false)]
#[case::a_list("[1]", false)]
fn recognition_follows_is_json_object(#[case] text: &str, #[case] want: bool) {
    assert_eq!(semaffore_rules::jsonlogic::is_json_logic(text), want);
}

#[rstest]
#[case::empty_object_validatejsonlogic("{}")]
#[case::null_validatejsonlogic("null")]
#[case::unknown_operator_isoperator(r#"{"nope":[1]}"#)]
#[case::unknown_operator_in_a_list(r#"{"and":[{"nope":1}]}"#)]
#[case::validatejsonlogic_not_of_null(r#"{"!":null}"#)]
#[case::validatejsonlogic_not_not_of_null(r#"{"!!":null}"#)]
#[case::validatejsonlogic_abs_of_null(r#"{"abs":null}"#)]
fn load_errors(#[case] query: &str) {
    assert_eq!(
        Query::parse(query).err(),
        Some(ParseError::JsonLogic(JsonLogicError::Invalid))
    );
}

// under Miri the deepest document is 1,000 levels: past every depth limit, without megabytes to read
const DEEPEST: usize = if cfg!(miri) { 1000 } else { 100_000 };
const LONG_ELEMENTS: usize = if cfg!(miri) { 10_001 } else { 200_000 };

/// Either it compiles within the depth limit or it is refused; it never overflows.
#[rstest]
#[case::ten(10)]
#[case::sixty(60)]
#[case::a_hundred(100)]
#[case::a_hundred_and_twenty(120)]
#[case::a_thousand(1000)]
#[case::the_deepest(DEEPEST)]
fn hostile_documents_do_not_blow_the_stack(#[case] depth: usize) {
    let doc = format!("{}1{}", r#"{"!":["#.repeat(depth), "]}".repeat(depth));
    let _ = Query::parse(&doc);
}

#[rstest]
#[case::a_deep_document(format!("{}1{}", r#"{"!":"#.repeat(100), "}".repeat(100)))]
#[case::a_long_document(format!("{{\"and\":[{}]}}", vec!["true"; LONG_ELEMENTS].join(",")))]
fn a_hostile_document_hits_the_limit(#[case] doc: String) {
    assert!(matches!(
        Query::parse(&doc),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(_)))
    ));
}

// one limit, measured on the JSON text: 64 levels load, 65 do not (the JSON reader's own limit is 128)
#[rstest]
#[case::objects(
    |levels| format!("{}1{}", r#"{"!":"#.repeat(levels), "}".repeat(levels)),
    64
)]
#[case::lists(
    |levels| format!("{{\"in\":[1,{}1{}]}}", "[".repeat(levels), "]".repeat(levels)),
    62
)]
fn nesting_limit_is_64_levels_of_arrays_and_objects(
    #[case] nested: fn(usize) -> String,
    #[case] most: usize,
) {
    assert!(Query::parse(&nested(most)).is_ok());
    assert!(matches!(
        Query::parse(&nested(most.saturating_add(1))),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(_)))
    ));
}

fn build(next: &mut dyn FnMut() -> u64, ops: &[&str], depth: u32) -> Value {
    let pick = next();
    if depth == 0 || pick.is_multiple_of(5) {
        return match pick % 7 {
            0 => Value::Null,
            1 => json!(true),
            2 => json!(pick % 100),
            3 => json!(
                ["a.b", "items", "tags", "current", "accumulator"]
                    .get(usize::try_from(next() % 5).unwrap_or(0))
                    .copied()
                    .unwrap_or("a.b")
            ),
            4 => json!(-0.5),
            5 => json!(""),
            _ => json!("targetingKey"),
        };
    }
    if pick % 5 == 1 {
        let len = next() % 7;
        return Value::Array(
            (0..len)
                .map(|_| build(next, ops, depth.saturating_sub(1)))
                .collect(),
        );
    }
    let op = ops
        .get(
            usize::try_from(next())
                .unwrap_or(0)
                .checked_rem(ops.len())
                .unwrap_or(0),
        )
        .copied()
        .unwrap_or("var");
    let mut map = Map::new();
    map.insert(op.to_owned(), build(next, ops, depth.saturating_sub(1)));
    Value::Object(map)
}

#[test]
fn arbitrary_documents_do_not_panic() {
    // a small deterministic generator in place of a fuzz target: the repository has none
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        seed >> 33
    };
    let ops = [
        "==",
        "!=",
        "===",
        "!==",
        "<",
        "<=",
        ">",
        ">=",
        "in",
        "var",
        "and",
        "or",
        "!",
        "!!",
        "if",
        "?:",
        "missing",
        "missing_some",
        "cat",
        "+",
        "-",
        "*",
        "/",
        "%",
        "min",
        "max",
        "abs",
        "contains_all",
        "contains_any",
        "contains_none",
        "inSegment",
        "nope",
        "map",
        "filter",
        "reduce",
        "all",
        "some",
        "none",
        "merge",
        "substr",
        "set",
    ];
    let attrs = attributes(&json!({
        "a": {"b": [1, "x"]},
        "n": 3,
        "s": "text",
        "items": [{"n": 1, "t": "a"}, {"n": 2, "t": "b"}, 3, "four", [5, 6], null],
        "tags": ["a", "b", "c"]
    }));
    let ctx = EvalContext::new(&attrs, "k", true);
    let mut compiled = 0_u32;
    // Miri runs this a thousand times slower; a few hundred documents cover the same code
    let documents = if cfg!(miri) { 300 } else { 20_000 };
    for _ in 0..documents {
        let doc = build(&mut next, &ops, 8).to_string();
        if let Ok(query) = Query::parse(&doc) {
            compiled += 1;
            let _ = query.evaluate(&ctx, &Members::default());
        }
    }
    assert!(
        compiled > documents / 200,
        "only {compiled} documents compiled"
    );
}

/// Members of segments; asks are recorded.
#[derive(Default)]
struct Members {
    members: BTreeSet<(String, String)>,
    asked: RefCell<Vec<String>>,
}

impl Members {
    fn with(entries: &[(&str, &str)]) -> Self {
        Self {
            members: entries
                .iter()
                .map(|(s, k)| ((*s).to_owned(), (*k).to_owned()))
                .collect(),
            asked: RefCell::default(),
        }
    }
}

impl Members {
    fn membership(&self, segment: &str, subject: Option<&Value>) -> SegmentState {
        let Some(id) = subject.and_then(Value::as_str) else {
            return SegmentState::NotMember;
        };
        self.asked.borrow_mut().push(format!("{segment}:{id}"));
        if self.members.contains(&(segment.to_owned(), id.to_owned())) {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        }
    }
}

impl SegmentLookup for Members {
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: self.membership(segment, subject),
            status: SegmentStatus::Healthy,
        }
    }
}

fn in_seg(attr: &str, name: &str) -> String {
    format!(r#"{{"inSegment":[{{"var":"{attr}"}},"{name}"]}}"#)
}

fn plan_is(plan: &str) -> String {
    format!(r#"{{"==":[{{"var":"plan"}},"{plan}"]}}"#)
}

fn x() -> String {
    in_seg("targetingKey", "x")
}

fn y() -> String {
    in_seg("targetingKey", "y")
}

/// The rows are those of semaphore's `TestSegmentLookupsFollowTheOrderOfTheOperands` and (`operators_`)
/// `TestSegmentJSONLogicOperators`: query, (plan, key), members, want, lookups.
#[rstest]
#[case::false_and_a_segment(
format!(r#"{{"and":[{},{x}]}}"#, plan_is("free"), x = x()),
            ("pro", "alice"),
            &[("x", "alice")],
            Match::No, &[]
)]
#[case::true_or_a_segment(
format!(r#"{{"or":[{},{x}]}}"#, plan_is("pro"), x = x()),
            ("pro", "bob"),
            &[],
            Match::Yes, &[]
)]
#[case::true_and_a_segment(
format!(r#"{{"and":[{},{x}]}}"#, plan_is("pro"), x = x()),
            ("pro", "alice"),
            &[("x", "alice")],
            Match::Yes, &["x:alice"]
)]
#[case::a_segment_or_true(
format!(r#"{{"or":[{x},{}]}}"#, plan_is("pro"), x = x()),
            ("pro", "bob"),
            &[],
            Match::Yes, &["x:bob"]
)]
#[case::nested_not(
format!(
                r#"{{"or":[{{"!":{{"or":[{},{x}]}}}},{}]}}"#,
                plan_is("pro"),
                in_seg("targetingKey", "z"), x = x()),
            ("pro", "bob"),
            &[("z", "bob")],
            Match::Yes, &["z:bob"]
)]
#[case::a_term_without_an_identifier(
format!(r#"{{"and":[{x},{}]}}"#, in_seg("missing", "y"), x = x()),
            ("pro", "alice"),
            &[("x", "alice")],
            Match::No, &["x:alice"]
)]
#[case::operators_not_not_of_a_member(
format!(r#"{{"!!":{x}}}"#, x = x()),
            ("pro", "alice"),
            &[("x", "alice")],
            Match::Yes, &["x:alice"]
)]
#[case::operators_not_not_of_a_non_member_in_a_list(
format!(r#"{{"!!":[{x}]}}"#, x = x()),
            ("pro", "bob"),
            &[("x", "alice")],
            Match::No, &["x:bob"]
)]
#[case::operators_not_of_a_non_member(
format!(r#"{{"!":{x}}}"#, x = x()),
            ("pro", "bob"),
            &[("x", "alice")],
            Match::Yes, &["x:bob"]
)]
#[case::operators_nested_attribute_missing(
in_seg("user.id", "x"),
            ("pro", "bob"),
            &[("x", "alice")],
            Match::No, &[]
)]
#[case::both_terms(
format!(r#"{{"or":[{x},{y}]}}"#, x = x(), y = y()),
            ("pro", "bob"),
            &[("y", "bob")],
            Match::Yes, &["x:bob", "y:bob"]
)]
fn segments_follow_the_order_of_the_operands(
    #[case] query: String,
    #[case] subject: (&str, &str),
    #[case] members: &[(&str, &str)],
    #[case] want: Match,
    #[case] lookups: &[&str],
) {
    let parsed = Query::parse(&query).unwrap();
    let (plan, key) = subject;
    let attrs = attributes(&json!({"plan": plan}));
    let lookup = Members::with(members);
    let got = parsed.evaluate(&EvalContext::new(&attrs, key, false), &lookup);
    let asked = lookup.asked.borrow().clone();
    assert_eq!(got, Ok(want));
    assert_eq!(asked, lookups);
}

#[test]
fn segment_terms_are_collected_once() {
    let query = Query::parse(&format!(
        r#"{{"or":[{},{},{}]}}"#,
        in_seg("targetingKey", "x"),
        in_seg("targetingKey", "x"),
        in_seg("user.id", "y")
    ))
    .unwrap();
    let terms: Vec<(Vec<String>, String)> = query
        .terms
        .iter()
        .map(|t| (t.path.clone(), t.name.clone()))
        .collect();
    assert_eq!(
        terms,
        vec![
            (vec!["targetingKey".to_owned()], "x".to_owned()),
            (vec!["user".to_owned(), "id".to_owned()], "y".to_owned()),
        ]
    );
}

/// A query of `count` segment terms, each with a name of its own.
fn many_terms(count: usize) -> String {
    let terms: Vec<String> = (0..count)
        .map(|i| in_seg("targetingKey", &format!("s{i:02}")))
        .collect();
    format!(r#"{{"or":[{}]}}"#, terms.join(","))
}

#[rstest]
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
#[case::testsegmentrulewithtoomanyterms(
    many_terms(33),
    "invalid segment() term at $.or[32].inSegment: at most 32 segment terms in a query"
)]
fn segment_term_errors(#[case] query: String, #[case] want: &str) {
    let got = Query::parse(&query).err().map(|e| e.to_string());
    assert_eq!(got.as_deref(), Some(want));
}

#[test]
fn as_many_segment_terms_as_the_limit_are_taken() {
    assert!(Query::parse(&many_terms(32)).is_ok());
}

const BIG_ELEMENTS: usize = 15_000;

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

// the Go library has no limit: 100 000 steps of array operators per evaluation here
#[rstest]
#[case::within_the_steps(all_of_a_long_list(1), Ok(true))]
#[case::past_the_steps(all_of_a_long_list(2), Err(EvalError::JsonLogicLimit))]
// a text that doubles on every step stops at the byte cap
#[case::a_text_that_doubles(
    r#"{"reduce":[[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25],
        {"cat":[{"var":"accumulator"},{"var":"accumulator"}]},"x"]}"#
        .to_owned(),
    Err(EvalError::JsonLogicLimit)
)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn work_is_bounded_with_a_typed_error(
    #[case] query: String,
    #[case] want: Result<bool, EvalError>,
) {
    let attrs = attributes(&json!({"n": 1}));
    let ctx = EvalContext::new(&attrs, "k", false);
    assert_eq!(Query::parse(&query).unwrap().matches(&ctx), want);
}

// ValidateJsonLogic: a null inside a list is skipped, a var with a null name is a var, several keys are data
#[rstest]
#[case::a_null_inside_a_list(r#"{"!":[null]}"#)]
#[case::a_var_with_a_null_name(r#"{"var":null}"#)]
#[case::nulls_compared(r#"{"==":[null,null]}"#)]
#[case::several_keys_are_data(r#"{"and":[true,{"var":"a"}],"x":null}"#)]
#[case::a_null_branch(r#"{"if":[{"var":"a"},1,null]}"#)]
fn validation_follows_is_valid(#[case] query: &str) {
    assert!(Query::parse(query).is_ok());
}

#[test]
fn a_document_past_the_reader_limit_says_so() {
    // 129 levels: the JSON reader stops at 128 on its own; the answer is the nesting limit, not a syntax error
    let deep = format!("{}1{}", r#"{"!":"#.repeat(129), "}".repeat(129));
    assert!(semaffore_rules::jsonlogic::is_json_logic(&deep));
    assert!(matches!(
        Query::parse(&deep),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(_)))
    ));
}

fn counted(doc: &str, attrs: &Value) -> (Result<Match, EvalError>, Usage) {
    let attrs = attributes(attrs);
    let ctx = EvalContext::new(&attrs, "k", false);
    // a document that does not compile is an error that no row expects
    JsonLogic::compile(doc).map_or(
        (
            Err(EvalError::JsonLogic),
            Usage {
                steps: 0,
                bytes: 0,
                evaluated: 0,
                built: 0,
            },
        ),
        |(compiled, _)| compiled.evaluate_counted(&ctx, &mut |_| Ok(Match::No)),
    )
}

fn many(item: &str, count: usize) -> String {
    vec![item; count].join(",")
}

#[test]
fn a_trailing_var_operand_is_evaluated_before_the_lookup() {
    // the library parses every value of a var before the lookup (`getVar`: `parseValues`): a substr of one operand fails
    let attrs = json!({"x": 1});
    let map = attributes(&attrs);
    let query = Query::parse(r#"{"var":["x",{"substr":["a"]},0]}"#).unwrap();
    assert_eq!(
        query.matches(&EvalContext::new(&map, "k", false)),
        Err(EvalError::JsonLogic)
    );
    assert_eq!(run(r#"{"var":["x",null,0]}"#, &attrs, "k"), Ok(true));
}

#[test]
fn a_text_over_the_document_limit_is_refused_before_it_is_read() {
    let text = format!("{{{}", "x".repeat(MAX_JSONLOGIC_BYTES));
    let error = Query::parse(&text).err().map(|e| e.to_string());
    assert!(
        error.is_some_and(|e| e.contains("bytes") || e.contains("limit") || e.contains("exceed")),
        "a limit error"
    );
}

fn ones(count: usize) -> String {
    many("1", count)
}

fn big_text() -> String {
    "x".repeat(600_000)
}

fn shared_lists() -> String {
    let mut shared = r#"{"map":[[0],[{"var":""},{"var":""}]]}"#.to_owned();
    for _ in 0..22 {
        shared = format!(r#"{{"map":[{shared},[{{"var":""}},{{"var":""}}]]}}"#);
    }
    shared
}

#[rstest]
// == of two long texts inside a filter (the scan is charged)
#[case::two_long_texts_compared_inside_a_filter(format!(
                r#"{{"filter":[[{}],{{"==":["{text_300k}","{text_300k}"]}}]}}"#,
                ones(2000), text_300k = "x".repeat(300_000)))]
// the final truthiness check of a result that shares lists at every level
#[case::a_result_that_shares_lists_at_every_level(shared_lists())]
// in over a long list inside a filter
#[case::in_over_a_long_list_inside_a_filter(format!(
                r#"{{"filter":[[{}],{{"in":[{{"var":""}},[{}]]}}]}}"#,
                ones(1000),
                many("0", 100_000)
            ))]
// set of a long list inside a map
#[case::set_of_a_long_list_inside_a_map(format!(
                r#"{{"map":[[{}],{{"set":[{{"a":1,"b":2}},"k",[{}]]}}]}}"#,
                ones(100),
                many("7", 100_000)
            ))]
// cat of a long text inside a map
#[case::cat_of_a_long_text_inside_a_map(format!(
                r#"{{"map":[[{}],{{"cat":["{big_text}","y"]}}]}}"#,
                ones(50_000), big_text = big_text()))]
// merge of long lists inside a map
#[case::merge_of_long_lists_inside_a_map(format!(
                r#"{{"map":[[{}],{{"merge":[[{}],[{}]]}}]}}"#,
                ones(1000),
                ones(50_000),
                ones(50_000)
            ))]
// substr of a long text inside a map
#[case::substr_of_a_long_text_inside_a_map(format!(
                r#"{{"map":[[{}],{{"substr":["{big_text}",1,5]}}]}}"#,
                ones(50_000), big_text = big_text()))]
// contains_all of two long lists
#[case::contains_all_of_two_long_lists(format!(
                r#"{{"contains_all":[[{}],[{}]]}}"#,
                many("0", 30_000),
                many("0", 30_000)
            ))]
// in on a long text inside a filter
#[case::in_on_a_long_text_inside_a_filter(format!(
                r#"{{"filter":[[{}],{{"in":["q","{big_text}"]}}]}}"#,
                ones(50_000), big_text = big_text()))]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn hostile_shapes_end_in_the_limit_after_bounded_work(#[case] doc: String) {
    let (result, usage) = counted(&doc, &json!({}));
    assert_eq!(result, Err(EvalError::JsonLogicLimit));
    assert!(usage.steps <= MAX_STEPS, "{usage:?}");
    assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{usage:?}");
}

#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn produced_bytes_stay_under_the_cap_and_a_real_rule_costs_little() {
    // a stored value is charged: a few copies of a long list are refused before they are kept
    let doc = format!(
        r#"{{"map":[[{}],{{"set":[{{"a":1,"b":2}},"k",[{}]]}}]}}"#,
        many("1", 100),
        many("7", 20_000)
    );
    let (result, usage) = counted(&doc, &json!({}));
    assert_eq!(result, Err(EvalError::JsonLogicLimit));
    assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{usage:?}");
    // an ordinary rule
    let (result, usage) = counted(
        r#"{"and":[{"in":[{"var":"c"},["fr","de","nl"]]},{"some":[{"var":"tags"},{"==":[{"var":""},"b"]}]}]}"#,
        &json!({"c": "de", "tags": ["a", "b"]}),
    );
    assert_eq!(result, Ok(Match::Yes));
    assert!(usage.steps < 50 && usage.bytes < 1000, "{usage:?}");
}

const OVER_NODES: usize = MAX_JSONLOGIC_NODES + 1;

#[rstest]
#[case::too_many_nodes(format!(r#"{{"and":[{}]}}"#, many("true", OVER_NODES)), true)]
#[case::too_long_a_text(format!(r#"{{"in":[1,[{}]]}}"#, many("1", MAX_JSONLOGIC_BYTES)), true)]
// a long list of plain values is one node
#[case::a_long_list_of_values(format!(r#"{{"in":[1,[{}]]}}"#, many("1", 100_000)), false)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn the_document_has_its_own_bounds(#[case] text: String, #[case] refused: bool) {
    let got = JsonLogic::compile(&text).map(|_| ());
    if refused {
        assert!(matches!(got, Err(JsonLogicError::Limit(_))));
    } else {
        assert!(got.is_ok());
    }
}

/// `wraps` computed variable names around a long literal: each name is an `all` whose rule is the variable before it.
fn nested_names(wraps: usize) -> String {
    let zeros = vec!["0"; 1000].join(",");
    let mut rule = format!(r#"{{"cat":[[{zeros}]]}}"#);
    for _ in 0..wraps {
        rule = format!(r#"{{"var":{{"all":[[1],{rule}]}}}}"#);
    }
    rule
}

const HALF_STEPS: usize = MAX_STEPS / 2;

// 20 wraps are within the depth limit and, with a copy per operator, would be about a million literals
#[rstest]
#[case::three_wraps(3, 25)]
#[case::six_wraps(6, 40)]
#[case::nine_wraps(9, 55)]
#[case::twelve_wraps(12, 70)]
#[case::twenty_wraps(20, 110)]
fn nested_computed_names_compile_to_a_tree_as_large_as_the_text(
    #[case] wraps: usize,
    #[case] most_nodes: usize,
) {
    let (logic, _) = JsonLogic::compile(&nested_names(wraps)).unwrap();
    let nodes = logic.nodes();
    assert!(nodes <= most_nodes, "{nodes} nodes");

    let attributes = Map::new();
    let context = EvalContext::new(&attributes, "user", false);
    let (got, used) = logic.evaluate_counted(&context, &mut |_| Ok(Match::No));
    assert!(used.steps < HALF_STEPS, "{used:?}");
    // a computed name that the library cannot read: the `all` around the first name answers no name
    assert_eq!(got, Err(EvalError::JsonLogic));
}

#[test]
fn references_to_variables_count_against_the_node_limit() {
    // variables that can fail, each referred to by every one of the 20 operators around them
    let wrapped = |count: usize| {
        let variables = vec![r#"{"var":{"cat":["a"]}}"#; count].join(",");
        let mut rule = format!(r#"{{"or":[{variables}]}}"#);
        for _ in 0..20 {
            rule = format!(r#"{{"some":[[1],{rule}]}}"#);
        }
        rule
    };
    let nodes = JsonLogic::compile(&wrapped(100)).unwrap().0.nodes();
    assert!((2000..=MAX_JSONLOGIC_NODES).contains(&nodes), "{nodes}");

    // 600 variables are about 2 000 nodes of text and 12 000 references
    let got = JsonLogic::compile(&wrapped(600)).map(|(logic, _)| logic.nodes());
    assert!(
        matches!(&got, Err(JsonLogicError::Limit(error)) if error.max == MAX_JSONLOGIC_NODES),
        "{got:?}"
    );
}

/// The weight of what is compiled, without the text kept beside it.
fn compiled_weight(text: &str) -> usize {
    // a document that does not compile is heavier than any row allows
    JsonLogic::compile(text).map_or(usize::MAX, |(logic, _)| {
        logic.weight().saturating_sub(text.len())
    })
}

/// A list of 1 000 zeros as the subject of `map`, wrapped `wraps` times; `wrap` writes one level around the one below.
fn wrapped_list(wraps: usize, wrap: impl Fn(&str) -> String) -> String {
    let zeros = vec!["0"; 1000].join(",");
    (0..wraps).fold(format!(r#"{{"map":[[{zeros}],1]}}"#), |rule, _| wrap(&rule))
}

#[rstest]
#[case::a_list_that_holds_only_the_level_below(|rule: &str| format!(r#"{{"map":[[{rule}],1]}}"#))]
#[case::a_var_beside_each_inner_operator(
    |rule: &str| format!(r#"{{"map":[[{rule},{{"var":"a"}}],1]}}"#)
)]
fn a_compiled_rule_keeps_the_data_of_a_written_list_once(
    #[case] wrap: fn(&str) -> String,
    #[values(3, 6, 9, 20)] wraps: usize,
) {
    let text = wrapped_list(wraps, wrap);
    let weight = compiled_weight(&text);
    assert!(
        (1000..=text.len()).contains(&weight),
        "{weight} for {} bytes",
        text.len()
    );
}

/// Computed names, the shape that once doubled per level.
#[rstest]
#[case::three_wraps(3)]
#[case::six_wraps(6)]
#[case::nine_wraps(9)]
#[case::twenty_wraps(20)]
fn computed_names_weigh_no_more_than_their_text(#[case] wraps: usize) {
    let text = nested_names(wraps);
    let weight = compiled_weight(&text);
    assert!(weight <= text.len(), "{weight}");
}

// at the full size this one row is most of the crate's time under Miri; the crate has no `unsafe` code
const PLAIN_ELEMENTS: usize = if cfg!(miri) { 10_000 } else { 100_000 };

#[rstest]
#[case::in_a_list(format!(r#"{{"in":[1,[{}]]}}"#, many("1", PLAIN_ELEMENTS)))]
#[case::the_subject_of_a_map(format!(r#"{{"map":[[{}],1]}}"#, many("1", PLAIN_ELEMENTS)))]
fn a_large_plain_list_weighs_about_its_size(#[case] text: String) {
    let weight = compiled_weight(&text);
    let about = PLAIN_ELEMENTS..PLAIN_ELEMENTS.saturating_add(10);
    assert!(about.contains(&weight), "{weight}");
}

#[test]
fn a_name_that_is_a_number_is_still_a_rule() {
    // kept written out, longer than the text
    assert!(JsonLogic::compile(r#"{"var":1e300}"#).is_ok());
}

/// The default of a `var` in a written list is kept compiled, beside the list itself: once more at each level.
fn defaults(wraps: usize) -> String {
    wrapped_list(wraps, |rule| {
        format!(r#"{{"map":[[{{"var":["a",{rule}]}}],1]}}"#)
    })
}

#[test]
fn two_levels_of_kept_defaults_weigh_three_times_the_list() {
    let weight = compiled_weight(&defaults(2));
    assert!((3000..3200).contains(&weight), "{weight}");
}

#[rstest]
#[case::nine_wraps(9)]
#[case::twelve_wraps(12)]
fn a_rule_that_keeps_much_more_than_its_text_is_refused(#[case] wraps: usize) {
    let text = defaults(wraps);
    let max = text
        .len()
        .saturating_mul(MAX_WEIGHT_PER_BYTE)
        .saturating_add(WEIGHT_SLACK);
    let got = JsonLogic::compile(&text).map(|(logic, _)| logic.weight());
    assert!(
        matches!(&got, Err(JsonLogicError::Limit(error))
            if error.limit == Limit::Weight && error.max == max),
        "{got:?}"
    );
}

#[test]
fn rules_that_differ_only_in_an_operand_outside_the_tree_are_not_equal() {
    // the third operand of `map` is dropped from the tree but still bound by the `some` around it
    let rule = |name: &str| {
        format!(r#"{{"some":[[1],{{"or":[true,{{"map":[[1],1,{{"var":{name}}}]}}]}}]}}"#)
    };
    let compile = |text: &str| JsonLogic::compile(text).unwrap().0;
    let (boolean, null) = (compile(&rule("true")), compile(&rule("null")));
    assert_eq!(boolean.nodes(), null.nodes());
    assert_ne!(boolean, null);
    assert_eq!(boolean, compile(&rule("true")));
}

// the empty object that stands for the data is built by the evaluator: one slot more than a scalar
#[rstest]
#[case::an_object(json!({"x": 1}))]
#[case::a_list(json!([1]))]
fn an_object_put_in_a_written_list_is_charged(#[case] value: Value) {
    let doc = r#"{"some":[[1],{"some":[[{"var":"a"}],{"==":[1,1]}]}]}"#;
    let used = |value: Value| {
        let (result, usage) = counted(doc, &json!({ "a": value }));
        assert_eq!(result, Ok(Match::Yes));
        usage.bytes
    };
    assert_eq!(used(value), used(json!("s")).saturating_add(32));
}

#[rstest]
#[case::looked_up(r#"{"var":{"var":"n"}}"#)]
#[case::bound_before_the_first_element(r#"{"some":[[1],{"or":[true,{"var":{"var":"n"}}]}]}"#)]
fn the_copy_of_a_computed_name_is_charged(#[case] doc: &str) {
    let used = |length: usize| counted(doc, &json!({"n": "x".repeat(length)})).1.bytes;
    assert_eq!(used(1001), used(1).saturating_add(1000));
}

/// `count` copies of `item`, wrapped in `wraps` more lists.
fn nested(item: &Value, count: usize, wraps: usize) -> Value {
    (0..wraps).fold(Value::Array(vec![item.clone(); count]), |inner, _| {
        Value::Array(vec![inner])
    })
}

/// The bytes charged for `doc` over 50 copies of `item`, wrapped in `wraps` more lists.
fn charged(doc: &str, item: &Value, wraps: usize) -> usize {
    counted(doc, &json!({"v": nested(item, 50, wraps)})).1.bytes
}

// 50 digits and 49 commas, joined once more at each level
#[rstest]
#[case::cat(r#"{"cat":[{"var":"v"}]}"#)]
#[case::substr(r#"{"substr":[{"var":"v"},0]}"#)]
#[case::within(r#"{"in":[{"var":"v"},"x"]}"#)]
fn the_text_of_a_list_is_charged_at_every_level(#[case] doc: &str) {
    assert_eq!(
        charged(doc, &json!(7), 8),
        charged(doc, &json!(7), 0).saturating_add(8 * 99)
    );
}

#[test]
fn a_number_in_a_list_is_charged_by_its_length() {
    // as its own text and in the joined one
    let doc = r#"{"in":[{"var":"v"},"x"]}"#;
    assert_eq!(
        charged(doc, &json!(1_234_567), 0),
        charged(doc, &json!(7), 0) + 2 * 50 * 6
    );
}

#[test]
#[cfg_attr(miri, ignore = "slow under Miri; this crate forbids unsafe code")]
fn a_long_text_joined_at_many_levels_is_over_the_budget() {
    let attrs = json!({"v": nested(&json!(1e308), 1000, 40)});
    let (result, usage) = counted(r#"{"cat":[{"var":"v"}]}"#, &attrs);
    assert_eq!(result, Err(EvalError::JsonLogicLimit), "{usage:?}");
}
