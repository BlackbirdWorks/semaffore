//! Long `and`/`or` chains and the limits of `rules/parser/limits.go`: Go has no limit on the length of a chain, only
//! on tokens and nesting, so a chain of thousands of terms must parse, evaluate, clone, compare and drop without a
//! stack frame per term. The chain rows run on a thread with a small stack, so they prove the absence of recursion.

use semaffore_rules::jsonlogic::MAX_JSON_DEPTH;
use semaffore_rules::limits::{
    Limit, LimitError, MAX_LIST_ELEMENTS, MAX_NESTING_DEPTH, MAX_PATH_DEPTH, MAX_QUERY_BYTES,
    MAX_TOKENS,
};
use semaffore_rules::{EvalContext, ParseError, Query};
use serde_json::{Map, Value, json};

const SMALL_STACK: usize = 256 * 1024;
// Miri runs each term thousands of times slower; the recursion the rows look for is the same at any length
const TERMS: usize = if cfg!(miri) { 100 } else { 12_000 };
const TRUE_TERM: &str = "a eq 1";
const FALSE_TERM: &str = "a eq 2";

/// Terms joined with `op`, the term at `at` (when given) being `odd` and the others `base`.
fn chain(op: &str, terms: usize, base: &str, odd: &str, at: Option<usize>) -> String {
    let parts: Vec<&str> = (0..terms)
        .map(|i| if Some(i) == at { odd } else { base })
        .collect();
    parts.join(&format!(" {op} "))
}

/// `None` when the thread could not start or panicked.
/// `F or T and F or T ...`: every operator differs from the one before, so the chain folds to the left through
/// 12,000 operators without ever being a chain of one operator.
fn alternating() -> String {
    let mut rule = String::new();
    for i in 0..TERMS {
        if i > 0 {
            rule.push_str(if i % 2 == 1 { " or " } else { " and " });
        }
        rule.push_str(if i % 2 == 0 { FALSE_TERM } else { TRUE_TERM });
    }
    rule
}

fn on_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let handle = std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .ok()?;
    handle.join().ok()
}

fn matches(rule: &str) -> Result<bool, String> {
    let attrs: Map<String, Value> = json!({"a": 1}).as_object().cloned().unwrap_or_default();
    let ctx = EvalContext::new(&attrs, "", false);
    let query = Query::parse(rule).map_err(|e| e.to_string())?;
    let copy = query.clone();
    assert_eq!(copy, query, "a clone of a long chain is equal");
    query.matches(&ctx).map_err(|e| e.to_string())
}

#[test]
fn a_chain_of_12000_terms_evaluates_like_go_on_a_small_stack() {
    struct Case {
        name: &'static str,
        rule: String,
        want: bool,
    }
    let middle = Some(TERMS / 2);
    let last = Some(TERMS - 1);
    let cases = vec![
        Case {
            name: "and, all true",
            rule: chain("and", TERMS, TRUE_TERM, FALSE_TERM, None),
            want: true,
        },
        Case {
            name: "and, false first",
            rule: chain("and", TERMS, TRUE_TERM, FALSE_TERM, Some(0)),
            want: false,
        },
        Case {
            name: "and, false middle",
            rule: chain("and", TERMS, TRUE_TERM, FALSE_TERM, middle),
            want: false,
        },
        Case {
            name: "and, false last",
            rule: chain("and", TERMS, TRUE_TERM, FALSE_TERM, last),
            want: false,
        },
        Case {
            name: "or, all false",
            rule: chain("or", TERMS, FALSE_TERM, TRUE_TERM, None),
            want: false,
        },
        Case {
            name: "or, true first",
            rule: chain("or", TERMS, FALSE_TERM, TRUE_TERM, Some(0)),
            want: true,
        },
        Case {
            name: "or, true middle",
            rule: chain("or", TERMS, FALSE_TERM, TRUE_TERM, middle),
            want: true,
        },
        Case {
            name: "or, true last",
            rule: chain("or", TERMS, FALSE_TERM, TRUE_TERM, last),
            want: true,
        },
        Case {
            name: "alternating and/or, left to right",
            rule: alternating(),
            want: true,
        },
    ];
    for case in cases {
        let got = on_small_stack({
            let rule = case.rule.clone();
            move || matches(&rule)
        });
        assert_eq!(got, Some(Ok(case.want)), "{}", case.name);
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn the_token_limit_counts_every_token_and_blank_as_go_does() {
    struct Case {
        name: &'static str,
        terms: usize,
        want: Option<LimitError>,
    }
    // a term is 8 tokens (the blanks are tokens): 8n-3 tokens for n terms joined with "or"
    let at_limit = (MAX_TOKENS + 3) / 8;
    let cases = [
        Case {
            name: "terms at the limit",
            terms: at_limit,
            want: None,
        },
        Case {
            name: "terms over the limit",
            terms: at_limit + 1,
            want: Some(LimitError {
                limit: Limit::Tokens,
                value: MAX_TOKENS + 1,
                max: MAX_TOKENS,
            }),
        },
        Case {
            name: "16000 terms",
            terms: 16_000,
            want: Some(LimitError {
                limit: Limit::Tokens,
                value: MAX_TOKENS + 1,
                max: MAX_TOKENS,
            }),
        },
    ];
    for case in cases {
        let rule = chain("or", case.terms, TRUE_TERM, FALSE_TERM, None);
        let got = on_small_stack(move || Query::parse(&rule).map(|_| ())).unwrap();
        match case.want {
            None => assert_eq!(got, Ok(()), "{}", case.name),
            Some(limit) => {
                assert_eq!(got, Err(ParseError::Limit(limit)), "{}", case.name);
                assert_eq!(
                    limit.to_string(),
                    "query exceeds a limit: the number of tokens is 100001, the limit is 100000",
                    "{}",
                    case.name
                );
            }
        }
    }
}

#[test]
fn nesting_is_limited_at_200_levels() {
    let nest = |depth: usize| format!("{}a eq 1{}", "(".repeat(depth), ")".repeat(depth));
    assert_eq!(matches(&nest(MAX_NESTING_DEPTH)), Ok(true), "200 levels");
    let got = Query::parse(&nest(MAX_NESTING_DEPTH + 1)).map(|_| ());
    assert_eq!(
        got,
        Err(ParseError::Limit(LimitError {
            limit: Limit::Nesting,
            value: MAX_NESTING_DEPTH + 1,
            max: MAX_NESTING_DEPTH
        })),
        "201 levels"
    );
    let not_nest = "not (".repeat(MAX_NESTING_DEPTH + 1);
    assert!(
        matches!(Query::parse(&not_nest), Err(ParseError::Limit(l)) if l.limit == Limit::Nesting),
        "201 levels of not ("
    );
}

/// Each limit of the parsers, at the limit and one past it, with the error that names it.
#[test]
fn each_limit_is_refused_one_past_it_with_its_own_error() {
    struct Row {
        name: &'static str,
        limit: Limit,
        max: usize,
        error: fn(LimitError) -> ParseError,
        rule: fn(usize) -> String,
    }
    let rows = [
        Row {
            name: "the bytes of a rule",
            limit: Limit::Bytes,
            max: MAX_QUERY_BYTES,
            error: ParseError::Limit,
            rule: |n| format!("a eq \"{}\"", "x".repeat(n - "a eq \"\"".len())),
        },
        Row {
            name: "the depth of a path",
            limit: Limit::Path,
            max: MAX_PATH_DEPTH,
            error: ParseError::Limit,
            rule: |n| format!("{} eq 1", vec!["a"; n].join(".")),
        },
        Row {
            name: "the elements of a list",
            limit: Limit::Elements,
            max: MAX_LIST_ELEMENTS,
            error: ParseError::Limit,
            rule: |n| format!("a in [{}]", vec!["1"; n].join(",")),
        },
        Row {
            name: "a list inside parentheses",
            limit: Limit::Nesting,
            max: MAX_NESTING_DEPTH,
            error: ParseError::Limit,
            rule: |n| format!("{}a in [1]{}", "(".repeat(n - 1), ")".repeat(n - 1)),
        },
        Row {
            name: "the depth of a JSON Logic rule",
            limit: Limit::Nesting,
            max: MAX_JSON_DEPTH,
            error: |l| ParseError::JsonLogic(l.into()),
            rule: |n| format!("{}true{}", "{\"!\":".repeat(n), "}".repeat(n)),
        },
    ];
    // Miri parses a rule of megabytes for hours: it takes the limits of a few hundred terms or levels, the native runs
    // all of them. The crate forbids unsafe code, and the parsers are the same at any size
    for row in rows
        .iter()
        .filter(|row| !cfg!(miri) || row.max <= MAX_NESTING_DEPTH)
    {
        let at = Query::parse(&(row.rule)(row.max)).map(|_| ());
        assert_eq!(at, Ok(()), "{}: at the limit", row.name);
        let past = Query::parse(&(row.rule)(row.max + 1)).map(|_| ());
        let want = (row.error)(LimitError {
            limit: row.limit,
            value: row.max + 1,
            max: row.max,
        });
        assert_eq!(past, Err(want), "{}: one past it", row.name);
    }
}
