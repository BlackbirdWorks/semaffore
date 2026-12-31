//! Rule texts with line breaks (`tools/golden/text`), run by semaphore's one-line form (`evalcore.StrTrim`) and its
//! parser: the one-line form, whether the text parses as written, whether its one-line form parses, and the answers.

use rstest::rstest;
use semaffore_rules::{EvalContext, Query, str_trim};
use serde_json::{Map, Value};

#[rstest]
#[case::rule_text_rows(include_str!("rule_text_rows.json"))]
fn str_trim_joins_the_lines_as_semaphore_does(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in rows {
        let rule = row["rule"].as_str().unwrap();
        let want = row["trim"].as_str().unwrap();
        let got = str_trim(rule);
        if got != want {
            failures.push(format!("{rule:?}: want {want:?} got {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[rstest]
#[case::rule_text_rows(include_str!("rule_text_rows.json"))]
fn the_parser_refuses_a_line_break_that_does_not_follow_a_space(#[case] text: &str) {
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
#[case::rule_text_rows(include_str!("rule_text_rows.json"))]
fn a_flag_rule_is_joined_before_it_is_parsed_and_answers_as_semaphore_does(#[case] text: &str) {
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
