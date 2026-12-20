//! JSON Logic queries. Each row names the Go function or test it was read from: the library
//! `diegoholiveira/jsonlogic` v3.12.1 (functions `equals`, `less`, `hardEquals`, `lookupVar`, `_in`, `negative`, ...),
//! semaphore's `flagdef` tests (`TestJSONLogicArithmeticOnMissingOperands`, `TestSegmentLookupsFollowTheOrderOfTheOperands`,
//! `TestSegmentJSONLogicOperators`, `TestSegmentRuleWithTooManyTerms`) and `isJSONLogicTruthy`.

use std::cell::RefCell;
use std::collections::BTreeSet;

use semaffore_rules::{
    EvalContext, JsonLogicError, Match, ParseError, Query, SegmentLookup, SegmentState,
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

#[test]
fn numbers_are_floats() {
    // 2^53 + 1 is not a float: the Go context holds float64, so both sides read 2^53
    let attrs = json!({"n": 9_007_199_254_740_993_i64});
    assert_eq!(
        run(r#"{"==":[{"var":"n"},9007199254740992]}"#, &attrs, "k"),
        Ok(true)
    );
    assert_eq!(
        run(r#"{"==":[{"var":"n"},9007199254740993]}"#, &attrs, "k"),
        Ok(true)
    );
}

#[test]
fn recognition_follows_is_json_object() {
    // evalcore.IsJSONObject: an object, or null, after JSON blanks; anything else is the query language
    assert!(semaffore_rules::jsonlogic::is_json_logic(
        " \n{\"var\":\"a\"}"
    ));
    assert!(semaffore_rules::jsonlogic::is_json_logic("null"));
    assert!(!semaffore_rules::jsonlogic::is_json_logic("a eq 1"));
    assert!(!semaffore_rules::jsonlogic::is_json_logic("{\"var\":"));
    assert!(!semaffore_rules::jsonlogic::is_json_logic("[1]"));
}

#[test]
fn load_errors() {
    let rows: [(&str, &str, JsonLogicError); 4] = [
        (
            "empty object (ValidateJsonLogic)",
            "{}",
            JsonLogicError::Invalid,
        ),
        ("null (ValidateJsonLogic)", "null", JsonLogicError::Invalid),
        (
            "unknown operator (isOperator)",
            r#"{"nope":[1]}"#,
            JsonLogicError::Invalid,
        ),
        (
            "unknown operator in a list",
            r#"{"and":[{"nope":1}]}"#,
            JsonLogicError::Invalid,
        ),
    ];
    for (name, query, want) in rows {
        assert_eq!(
            Query::parse(query).err(),
            Some(ParseError::JsonLogic(want)),
            "{name}"
        );
    }
}

#[test]
fn hostile_documents_do_not_blow_the_stack() {
    for depth in [10_usize, 60, 100, 120, 1000, 100_000] {
        let doc = format!("{}1{}", r#"{"!":["#.repeat(depth), "]}".repeat(depth));
        // either it compiles within the depth limit or it is refused; it never overflows
        let _ = Query::parse(&doc);
    }
    let deep = format!("{}1{}", r#"{"!":"#.repeat(100), "}".repeat(100));
    assert!(matches!(
        Query::parse(&deep),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(_)))
    ));
    let long = format!("{{\"and\":[{}]}}", vec!["true"; 200_000].join(","));
    assert!(Query::parse(&long).is_err());
}

#[test]
fn nesting_limit_is_64_levels_of_arrays_and_objects() {
    // one limit, measured on the JSON text: 64 levels load, 65 do not (the JSON reader's own limit is 128)
    let nested = |levels: usize| format!("{}1{}", r#"{"!":"#.repeat(levels), "}".repeat(levels));
    assert!(Query::parse(&nested(64)).is_ok());
    assert!(matches!(
        Query::parse(&nested(65)),
        Err(ParseError::JsonLogic(JsonLogicError::Limit(_)))
    ));
    let lists = |levels: usize| {
        format!(
            "{{\"in\":[1,{}1{}]}}",
            "[".repeat(levels),
            "]".repeat(levels)
        )
    };
    assert!(Query::parse(&lists(62)).is_ok());
    assert!(matches!(
        Query::parse(&lists(63)),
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
            3 => json!("a.b"),
            4 => json!(-0.5),
            5 => json!(""),
            _ => json!("targetingKey"),
        };
    }
    if pick % 5 == 1 {
        let len = next() % 4;
        return Value::Array(
            (0..len)
                .map(|_| build(next, ops, depth.saturating_sub(1)))
                .collect(),
        );
    }
    let op = ops
        .get(usize::try_from(next() % 33).unwrap_or(0))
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
    ];
    let attrs = attributes(&json!({"a": {"b": [1, "x"]}, "n": 3, "s": "text"}));
    let ctx = EvalContext::new(&attrs, "k", true);
    let mut compiled = 0_u32;
    for _ in 0..20_000 {
        let doc = build(&mut next, &ops, 5).to_string();
        if let Ok(query) = Query::parse(&doc) {
            compiled += 1;
            let _ = query.evaluate(&ctx, &Members::default());
        }
    }
    assert!(compiled > 100, "only {compiled} documents compiled");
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

impl SegmentLookup for Members {
    fn state(&self, segment: &str, subject: Option<&Value>) -> SegmentState {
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

fn in_seg(attr: &str, name: &str) -> String {
    format!(r#"{{"inSegment":[{{"var":"{attr}"}},"{name}"]}}"#)
}

/// A row of the segment test: name, query, plan, key, members, want, lookups.
type SegmentRow<'a> = (
    &'a str,
    String,
    &'a str,
    &'a str,
    Vec<(&'a str, &'a str)>,
    Match,
    Vec<&'a str>,
);

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the rows are the test: a table of cases"
)]
fn segments_follow_the_order_of_the_operands() {
    let plan_is = |plan: &str| format!(r#"{{"==":[{{"var":"plan"}},"{plan}"]}}"#);
    let x = in_seg("targetingKey", "x");
    let y = in_seg("targetingKey", "y");
    // (Go test row, query, plan, key, members, want, lookups)
    let rows: Vec<SegmentRow<'_>> = vec![
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: false and a segment",
            format!(r#"{{"and":[{},{x}]}}"#, plan_is("free")),
            "pro",
            "alice",
            vec![("x", "alice")],
            Match::No,
            vec![],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: true or a segment",
            format!(r#"{{"or":[{},{x}]}}"#, plan_is("pro")),
            "pro",
            "bob",
            vec![],
            Match::Yes,
            vec![],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: true and a segment",
            format!(r#"{{"and":[{},{x}]}}"#, plan_is("pro")),
            "pro",
            "alice",
            vec![("x", "alice")],
            Match::Yes,
            vec!["x:alice"],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: a segment or true",
            format!(r#"{{"or":[{x},{}]}}"#, plan_is("pro")),
            "pro",
            "bob",
            vec![],
            Match::Yes,
            vec!["x:bob"],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: nested not",
            format!(
                r#"{{"or":[{{"!":{{"or":[{},{x}]}}}},{}]}}"#,
                plan_is("pro"),
                in_seg("targetingKey", "z")
            ),
            "pro",
            "bob",
            vec![("z", "bob")],
            Match::Yes,
            vec!["z:bob"],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: a term without an identifier",
            format!(r#"{{"and":[{x},{}]}}"#, in_seg("missing", "y")),
            "pro",
            "alice",
            vec![("x", "alice")],
            Match::No,
            vec!["x:alice"],
        ),
        (
            "TestSegmentJSONLogicOperators: !! of a member",
            format!(r#"{{"!!":{x}}}"#),
            "pro",
            "alice",
            vec![("x", "alice")],
            Match::Yes,
            vec!["x:alice"],
        ),
        (
            "TestSegmentJSONLogicOperators: !! of a non member, in a list",
            format!(r#"{{"!!":[{x}]}}"#),
            "pro",
            "bob",
            vec![("x", "alice")],
            Match::No,
            vec!["x:bob"],
        ),
        (
            "TestSegmentJSONLogicOperators: ! of a non member",
            format!(r#"{{"!":{x}}}"#),
            "pro",
            "bob",
            vec![("x", "alice")],
            Match::Yes,
            vec!["x:bob"],
        ),
        (
            "TestSegmentJSONLogicOperators: nested attribute, missing",
            in_seg("user.id", "x"),
            "pro",
            "bob",
            vec![("x", "alice")],
            Match::No,
            vec![],
        ),
        (
            "TestSegmentLookupsFollowTheOrderOfTheOperands: both terms",
            format!(r#"{{"or":[{x},{y}]}}"#),
            "pro",
            "bob",
            vec![("y", "bob")],
            Match::Yes,
            vec!["x:bob", "y:bob"],
        ),
    ];
    let attrs_of = |plan: &str| attributes(&json!({"plan": plan}));
    let mut failures = Vec::new();
    for (name, query, plan, key, members, want, lookups) in rows {
        let parsed = Query::parse(&query).unwrap();
        let attrs = attrs_of(plan);
        let lookup = Members::with(&members);
        let got = parsed.evaluate(&EvalContext::new(&attrs, key, false), &lookup);
        let asked = lookup.asked.borrow().clone();
        if got != Ok(want) || asked != lookups {
            failures.push(format!(
                "{name}: want {want:?} {lookups:?} got {got:?} {asked:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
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

#[test]
fn segment_term_errors() {
    let x = in_seg("k", "a");
    let many = |n: usize| {
        let terms: Vec<String> = (0..n)
            .map(|i| in_seg("targetingKey", &format!("s{i:02}")))
            .collect();
        format!(r#"{{"or":[{}]}}"#, terms.join(","))
    };
    let rows: Vec<(&str, String, &str)> = vec![
        (
            "TestSegmentRuleEvaluatedWithoutValidation: inside an iterator",
            format!(r#"{{"some":[[1],{x}]}}"#),
            r#"invalid segment() term at $: inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside the operation "some""#,
        ),
        (
            "compile: one operand",
            r#"{"inSegment":[{"var":"a"}]}"#.to_owned(),
            r#"invalid segment() term at $.inSegment: want two operands: [{"var": "attribute"}, "segment-name"]"#,
        ),
        (
            "compile: a name that is not valid",
            r#"{"inSegment":[{"var":"a"},"Bad Name"]}"#.to_owned(),
            r#"invalid segment() term at $.inSegment[1]: invalid segment name "Bad Name": use 1 to 64 characters of a-z, 0-9, _ and -"#,
        ),
        (
            "compile: the attribute is not a var",
            r#"{"inSegment":["a","b"]}"#.to_owned(),
            r#"invalid segment() term at $.inSegment[0]: the attribute must be {"var": "name"}"#,
        ),
        (
            "compile: not in a leaf",
            format!(r#"{{"and":[{{"==":[1,{x}]}}]}}"#),
            r#"invalid segment() term at $.and[0]: inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside the operation "==""#,
        ),
        (
            "TestSegmentRuleWithTooManyTerms",
            many(33),
            "invalid segment() term at $.or[32].inSegment: at most 32 segment terms in a query",
        ),
    ];
    for (name, query, want) in rows {
        let got = Query::parse(&query).err().map(|e| e.to_string());
        assert_eq!(got.as_deref(), Some(want), "{name}");
    }
    assert!(Query::parse(&many(32)).is_ok());
}

#[test]
fn work_is_bounded_with_a_typed_error() {
    // the Go library has no limit: 100 000 steps of array operators per evaluation here
    let attrs = attributes(&json!({"n": 1}));
    let ctx = EvalContext::new(&attrs, "k", false);
    let big = vec!["1"; 60_000].join(",");
    let one = format!(r#"{{"all":[[{big}],{{">":[{{"var":""}},0]}}]}}"#);
    let two = format!(
        r#"{{"and":[{{"all":[[{big}],{{">":[{{"var":""}},0]}}]}},{{"all":[[{big}],{{">":[{{"var":""}},0]}}]}}]}}"#
    );
    assert_eq!(Query::parse(&one).unwrap().matches(&ctx), Ok(true));
    assert_eq!(
        Query::parse(&two).unwrap().matches(&ctx),
        Err(semaffore_rules::EvalError::JsonLogicLimit)
    );
    // a text that doubles on every step stops at the byte cap
    let doubling = r#"{"reduce":[[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25],
        {"cat":[{"var":"accumulator"},{"var":"accumulator"}]},"x"]}"#;
    assert_eq!(
        Query::parse(doubling).unwrap().matches(&ctx),
        Err(semaffore_rules::EvalError::JsonLogicLimit)
    );
}
