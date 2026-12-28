//! Long `and`/`or` chains and the limits of `rules/parser/limits.go`: Go has no limit on the length of a chain, only
//! on tokens and nesting, so a chain of thousands of terms must parse, evaluate, clone, compare and drop without a
//! stack frame per term. The chain rows run on a thread with a small stack, so they prove the absence of recursion.

use rstest::rstest;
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
const MIDDLE: Option<usize> = Some(TERMS / 2);
const LAST: Option<usize> = Some(TERMS - 1);
// a term is 8 tokens (the blanks are tokens): 8n-3 tokens for n terms joined with "or"
const AT_LIMIT: usize = (MAX_TOKENS + 3) / 8;
const OVER_LIMIT: usize = AT_LIMIT + 1;
const OVER_TOKENS: LimitError = LimitError {
    limit: Limit::Tokens,
    value: MAX_TOKENS + 1,
    max: MAX_TOKENS,
};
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

#[rstest]
#[case::and_all_true(chain("and", TERMS, TRUE_TERM, FALSE_TERM, None), true)]
#[case::and_false_first(chain("and", TERMS, TRUE_TERM, FALSE_TERM, Some(0)), false)]
#[case::and_false_middle(chain("and", TERMS, TRUE_TERM, FALSE_TERM, MIDDLE), false)]
#[case::and_false_last(chain("and", TERMS, TRUE_TERM, FALSE_TERM, LAST), false)]
#[case::or_all_false(chain("or", TERMS, FALSE_TERM, TRUE_TERM, None), false)]
#[case::or_true_first(chain("or", TERMS, FALSE_TERM, TRUE_TERM, Some(0)), true)]
#[case::or_true_middle(chain("or", TERMS, FALSE_TERM, TRUE_TERM, MIDDLE), true)]
#[case::or_true_last(chain("or", TERMS, FALSE_TERM, TRUE_TERM, LAST), true)]
#[case::alternating_and_or_left_to_right(alternating(), true)]
fn a_chain_of_12000_terms_evaluates_like_go_on_a_small_stack(
    #[case] rule: String,
    #[case] want: bool,
) {
    let got = on_small_stack(move || matches(&rule));
    assert_eq!(got, Some(Ok(want)));
}

#[rstest]
#[case::terms_at_the_limit(AT_LIMIT, None)]
#[case::terms_over_the_limit(OVER_LIMIT, Some(OVER_TOKENS))]
#[case::sixteen_thousand_terms(16_000, Some(OVER_TOKENS))]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; this crate forbids unsafe code; runs in normal CI"
)]
fn the_token_limit_counts_every_token_and_blank_as_go_does(
    #[case] terms: usize,
    #[case] want: Option<LimitError>,
) {
    let rule = chain("or", terms, TRUE_TERM, FALSE_TERM, None);
    let got = on_small_stack(move || Query::parse(&rule).map(|_| ())).unwrap();
    match want {
        None => assert_eq!(got, Ok(())),
        Some(limit) => {
            assert_eq!(got, Err(ParseError::Limit(limit)));
            assert_eq!(
                limit.to_string(),
                "query exceeds a limit: the number of tokens is 100001, the limit is 100000"
            );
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
// Miri parses a rule of megabytes for hours: it takes the limits of a few hundred terms or levels, the native runs all of
// them. The crate forbids unsafe code, and the parsers are the same at any size
#[rstest]
#[cfg_attr(miri, ignore = "megabytes of input; runs in normal CI")]
#[case::the_bytes_of_a_rule(
    Limit::Bytes,
    MAX_QUERY_BYTES,
    ParseError::Limit,
    |n: usize| format!("a eq \"{}\"", "x".repeat(n.saturating_sub("a eq \"\"".len())))
)]
#[case::the_depth_of_a_path(
    Limit::Path,
    MAX_PATH_DEPTH,
    ParseError::Limit,
    |n: usize| format!("{} eq 1", vec!["a"; n].join("."))
)]
#[cfg_attr(miri, ignore = "half a million elements; runs in normal CI")]
#[case::the_elements_of_a_list(
    Limit::Elements,
    MAX_LIST_ELEMENTS,
    ParseError::Limit,
    |n: usize| format!("a in [{}]", vec!["1"; n].join(","))
)]
#[case::a_list_inside_parentheses(
    Limit::Nesting,
    MAX_NESTING_DEPTH,
    ParseError::Limit,
    |n: usize| format!("{}a in [1]{}", "(".repeat(n.saturating_sub(1)), ")".repeat(n.saturating_sub(1)))
)]
#[case::the_depth_of_a_json_logic_rule(
    Limit::Nesting,
    MAX_JSON_DEPTH,
    |l: LimitError| ParseError::JsonLogic(l.into()),
    |n: usize| format!("{}true{}", "{\"!\":".repeat(n), "}".repeat(n))
)]
fn each_limit_is_refused_one_past_it_with_its_own_error(
    #[case] limit: Limit,
    #[case] max: usize,
    #[case] error: fn(LimitError) -> ParseError,
    #[case] rule: fn(usize) -> String,
) {
    let at = Query::parse(&rule(max)).map(|_| ());
    assert_eq!(at, Ok(()), "at the limit");
    let past = Query::parse(&rule(max.saturating_add(1))).map(|_| ());
    let want = error(LimitError {
        limit,
        value: max.saturating_add(1),
        max,
    });
    assert_eq!(past, Err(want), "one past it");
}
