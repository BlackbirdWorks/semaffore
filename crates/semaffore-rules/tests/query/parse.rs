//! `Query::parse` and `Query::parse_rule`.

use rstest::rstest;
use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value};

#[rstest]
#[case::rule_text_rows(include_str!("../fixtures/rule_text_rows.json"))]
fn parse_the_parser_refuses_a_line_break_that_does_not_follow_a_space(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in rows {
        let rule = row["rule"].as_str().unwrap();
        let want = row["parses"].as_bool().unwrap();
        let got = Query::parse(rule).is_ok();
        if got != want {
            failures.push(format!("{rule:?}: Go parses {want}, got {got}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[rstest]
#[case::rule_text_rows(include_str!("../fixtures/rule_text_rows.json"))]
fn parse_rule_a_flag_rule_is_joined_before_it_is_parsed_and_answers_as_semaphore_does(
    #[case] text: &str,
) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in rows {
        let rule = row["rule"].as_str().unwrap();
        let query = Query::parse_rule(rule);
        let want_parses = row["trimParses"].as_bool().unwrap();
        if query.is_ok() != want_parses {
            failures.push(format!(
                "{rule:?}: Go parses {want_parses}, got {:?}",
                query.as_ref().err()
            ));
            continue;
        }
        let (Ok(query), Some(evals)) = (query, row["evals"].as_array()) else {
            continue;
        };
        for eval in evals {
            let attrs: Map<String, Value> = eval["context"].as_object().unwrap().clone();
            let ctx = EvalContext::new(&attrs, "", false);
            let got = query.matches(&ctx).ok();
            let want = eval["want"].as_bool();
            if got != want {
                failures.push(format!("{rule:?} {attrs:?}: want {want:?} got {got:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[rstest]
#[case::one_line("a eq 1", true)]
#[case::broken_after_a_space("a eq \n1", true)]
#[case::unfinished("a eq", false)]
#[case::empty("", false)]
fn parse_rule(#[case] rule: &str, #[case] want: bool) {
    assert_eq!(Query::parse_rule(rule).is_ok(), want);
}

#[rstest]
#[case::many_unicode_escapes(4_000)]
fn parse_unicode_escapes(#[case] count: usize) {
    let body = r"\u0041".repeat(count);
    let rule = format!(r#"a eq "{body}""#);
    assert!(Query::parse(&rule).is_ok());
}

#[rstest]
#[case::raw_newline_in_json_logic_string("{\"==\":[{\"var\":\"a\"},\"line1 \nline2\"]}", true)]
fn parse_rule_json_logic_after_trim(#[case] rule: &str, #[case] want: bool) {
    assert_eq!(Query::parse_rule(rule).is_ok(), want);
}
