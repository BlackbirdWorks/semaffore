//! Property tests of the rule parser and evaluator (fuzz target of `FuzzNewEvaluator` in semaphore): no panic, no hang,
//! no stack overflow on any text, and the answers are stable. The seed is the Go corpus entry plus the queries of the
//! Go table rows; a crash found by a run becomes a row of `REGRESSIONS`.

use std::time::Duration;

use proptest::prelude::{Just, Strategy, any, prop, prop_oneof, proptest};
use rstest::rstest;
use semaffore_rules::{EvalContext, Query};
use semaffore_testhelpers::gofuzz;
use serde_json::{Map, Value};

const LIMIT: Duration = Duration::from_secs(20);
/// The stack of a tokio worker thread, where the OFREP handlers and the flag loader run.
const STACK: usize = 2 * 1024 * 1024;

/// Texts that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

/// Parse `text` both ways and evaluate it against `context`; the answers must be the same twice.
fn exercise(text: String, context: Map<String, Value>) {
    gofuzz::bounded(LIMIT, STACK, move || {
        for parsed in [Query::parse(&text), Query::parse_rule(&text)] {
            let Ok(query) = parsed else { continue };
            for key in ["", "user-1"] {
                for anonymous in [false, true] {
                    let ctx = EvalContext::new(&context, key, anonymous);
                    let first = query.evaluate(&ctx, &semaffore_rules::NoSegments);
                    let second = query.evaluate(&ctx, &semaffore_rules::NoSegments);
                    assert_eq!(first, second, "unstable answer for {text:?}");
                    let _ = query.matches(&ctx);
                    let _ = query.subjects(&ctx);
                }
            }
        }
    })
    .unwrap();
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        (-1e6f64..1e6).prop_map(Value::from),
        "[a-zA-Z0-9.@ -]{0,12}".prop_map(Value::from),
        Just(Value::from("1.2.3")),
        Just(Value::from("2024-05-01T10:00:00Z")),
    ];
    leaf.prop_recursive(2, 12, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map("[abxy]", inner, 0..3)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

fn context() -> impl Strategy<Value = Map<String, Value>> {
    prop::collection::btree_map(
        prop_oneof![
            "[abxy]",
            Just("key".to_owned()),
            Just("anonymous".to_owned())
        ],
        json_value(),
        0..5,
    )
    .prop_map(|m| m.into_iter().collect())
}

fn path() -> impl Strategy<Value = String> {
    prop_oneof![
        "[abxy]",
        "[abxy]\\.[abxy]",
        Just("key".to_owned()),
        Just("targetingKey".to_owned()),
        Just("anonymous".to_owned()),
    ]
}

fn literal() -> impl Strategy<Value = String> {
    prop_oneof![
        any::<i64>().prop_map(|n| n.to_string()),
        (-1e6f64..1e6).prop_map(|f| format!("{f}")),
        "[a-zA-Z0-9 .@-]{0,10}".prop_map(|s| format!("\"{s}\"")),
        Just("true".to_owned()),
        Just("false".to_owned()),
        Just("null".to_owned()),
        "[0-9]{1,2}\\.[0-9]{1,2}\\.[0-9]{1,2}(-rc\\.[0-9])?".prop_map(String::from),
        prop::collection::vec(any::<i32>(), 0..5).prop_map(|v| format!(
            "[{}]",
            v.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )),
        prop::collection::vec("[a-z]{0,4}", 0..5).prop_map(|v| format!(
            "[{}]",
            v.iter()
                .map(|s| format!("\"{s}\""))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    ]
}

fn operator() -> impl Strategy<Value = &'static str> {
    prop::sample::select(vec![
        "eq", "ne", "gt", "lt", "ge", "le", "co", "sw", "ew", "in", "EQ", "In", "==", "!=", ">",
        "<", ">=", "<=", "not eq", "not in",
    ])
}

fn term() -> impl Strategy<Value = String> {
    prop_oneof![
        (path(), operator(), literal()).prop_map(|(p, o, l)| format!("{p} {o} {l}")),
        "[a-c]{1,3}".prop_map(|n| format!("key in segment(\"{n}\")")),
        path().prop_map(|p| format!("{p} pr")),
    ]
}

/// A mostly valid rule: terms joined by `and`/`or`, grouped with parentheses and `not`.
fn rule() -> impl Strategy<Value = String> {
    term().prop_recursive(4, 24, 3, |inner| {
        prop_oneof![
            (
                inner.clone(),
                prop::sample::select(vec!["and", "or", "AND", "OR"]),
                inner.clone()
            )
                .prop_map(|(a, o, b)| format!("{a} {o} {b}")),
            inner.clone().prop_map(|a| format!("({a})")),
            inner.prop_map(|a| format!("not ({a})")),
        ]
    })
}

/// A rule with random bytes of punctuation and keywords spliced in or cut out.
fn damaged() -> impl Strategy<Value = String> {
    (
        rule(),
        any::<prop::sample::Index>(),
        prop::sample::select(vec![
            "(", ")", "\"", "[", "]", ",", " and ", " or ", "not", "\\", "'", "\u{0}", "é", "\n",
            " ", "1e999", "-",
        ]),
        any::<bool>(),
    )
        .prop_map(|(mut text, at, piece, cut)| {
            let mut bounds: Vec<usize> = text.char_indices().map(|(i, _)| i).collect();
            bounds.push(text.len());
            let pos = *at.get(&bounds);
            if cut && pos < text.len() {
                text.remove(pos);
            } else {
                text.insert_str(pos, piece);
            }
            text
        })
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(200))]

    #[test]
    fn a_generated_rule_never_panics(text in rule(), ctx in context()) {
        exercise(text, ctx);
    }

    #[test]
    fn a_damaged_rule_never_panics(text in damaged(), ctx in context()) {
        exercise(text, ctx);
    }

    #[test]
    fn any_text_never_panics(text in "\\PC{0,200}", ctx in context()) {
        exercise(text, ctx);
    }

    #[test]
    fn token_soup_never_panics(
        tokens in prop::collection::vec(prop::sample::select(vec![
            "a", "b.c", "eq", "ne", "in", "co", "sw", "ew", "gt", "lt", "and", "or", "not", "(", ")", "[", "]", ",", "\"x\"",
            "1", "-2", "3.5", "1.2.3", "true", "null", "segment(\"s\")", "pr", "==", "!=", "\"", "\\", "{", "}", "$", "1e400",
        ]), 0..40),
        ctx in context(),
    ) {
        exercise(tokens.join(" "), ctx);
    }

    #[test]
    fn deep_nesting_is_bounded_without_a_stack_overflow(depth in prop_oneof![0usize..if cfg!(miri) { 40 } else { 260 }, 0usize..if cfg!(miri) { 80 } else { 4000 }], close in any::<bool>(), list in any::<bool>()) {
        let (open, shut) = if list { ("[", "]") } else { ("(", ")") };
        let body = if list { "1" } else { "a eq 1" };
        let tail = if close { shut.repeat(depth) } else { String::new() };
        let text = if list {
            format!("a in {}{body}{tail}", open.repeat(depth))
        } else {
            format!("{}{body}{tail}", open.repeat(depth))
        };
        exercise(text, Map::new());
    }

    #[test]
    fn a_long_text_is_bounded(unit in prop::sample::select(vec!["a eq 1 and ", "x in [1,", "((", "\"", "not ", "segment(\"a\") or "]), reps in 0usize..if cfg!(miri) { 40 } else { 30_000 }) {
        exercise(unit.repeat(reps), Map::new());
    }
}

#[rstest]
fn the_go_corpus_and_the_go_rows_never_panic() {
    let seed = include_str!("../fuzz_seeds/FuzzNewEvaluator-4ec6141365b8462e");
    let mut texts: Vec<String> = gofuzz::bytes(seed)
        .into_iter()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect();
    assert_eq!(texts.len(), 1, "the Go corpus entry has one value");
    let rows: Vec<Value> = serde_json::from_str(include_str!("../go_evaluate_rows.json")).unwrap();
    texts.extend(
        rows.iter()
            .filter_map(|r| r["query"].as_str().map(str::to_owned)),
    );
    for (_, text) in REGRESSIONS {
        texts.push((*text).to_owned());
    }
    for text in texts {
        exercise(text.clone(), Map::new());
        // every cut natively, a few under Miri
        for cut in (0..=text.len().min(300)).step_by(if cfg!(miri) { 97 } else { 1 }) {
            if let Some(head) = text.get(..cut) {
                exercise(head.to_owned(), Map::new());
            }
        }
    }
}

/// Every seed of the `rule_expression` fuzz target, read as the target reads it (the text before the first NUL), is a
/// rule that the parser accepts, so a run starts past it. The one that is refused is named with its reason.
#[rstest]
#[cfg_attr(miri, ignore = "reads a directory, which Miri isolation refuses")]
fn the_text_seeds_of_the_fuzz_target_parse() {
    // the Go corpus entry of `FuzzNewEvaluator` as written: a text that the parser must refuse without a panic
    const REFUSED: &str = "go_new_evaluator";
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fuzz/corpus/rule_expression"
    );
    let go = gofuzz::bytes(include_str!(
        "../fuzz_seeds/FuzzNewEvaluator-4ec6141365b8462e"
    ));
    let mut seen = 0_usize;
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        // libFuzzer names what a local run finds by its SHA-1: not a seed of the repository
        if name.len() == 40 && name.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let data = std::fs::read(entry.path()).unwrap();
        let head = data.split(|b| *b == 0).next().unwrap_or_default();
        let parsed = Query::parse(&String::from_utf8_lossy(head)).map(|_| ());
        if name == REFUSED {
            assert_eq!(go, [data], "{name} is the Go entry");
            assert!(parsed.is_err(), "{name}");
        } else {
            assert_eq!(parsed, Ok(()), "{name}");
        }
        seen = seen.saturating_add(1);
    }
    assert_eq!(seen, 10, "a new seed is read by this row: update the count");
}
