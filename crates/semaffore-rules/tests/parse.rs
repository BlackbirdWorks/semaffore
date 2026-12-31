//! Rule texts with line breaks (`tools/golden/text`), run by semaphore's one-line form (`evalcore.StrTrim`) and its
//! parser: the one-line form, whether the text parses as written, whether its one-line form parses, and the answers.

use rstest::rstest;
use serde_json::Value;

#[rstest]
#[case::rule_text_rows(include_str!("fixtures/rule_text_rows.json"))]
fn str_trim(#[case] text: &str) {
    let rows: Vec<Value> = serde_json::from_str(text).unwrap();
    let mut failures = Vec::new();
    for row in rows {
        let rule = row["rule"].as_str().unwrap();
        let want = row["trim"].as_str().unwrap();
        let got = semaffore_rules::str_trim(rule);
        if got != want {
            failures.push(format!("{rule:?}: want {want:?} got {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[rstest]
#[case::a_segment_call(r#"key in segment("a")"#, true)]
#[case::no_call("key eq 1", false)]
#[case::a_name_alone("segment eq 1", false)]
fn has_segment_call(#[case] rule: &str, #[case] want: bool) {
    assert_eq!(semaffore_rules::has_segment_call(rule), want);
}
