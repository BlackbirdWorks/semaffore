//! Segments written into a rule (semaphore `parser/inline_test.go`, `flagdef/inline_segments_test.go`).

#![cfg(test)]

use std::collections::HashMap;

use rstest::rstest;
use semaffore_rules::limits::MAX_QUERY_BYTES;
use semaffore_rules::{
    EvalContext, InlineError, Match, MemberList, NoSegments, NotWritable, ParseError, Query,
    SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus,
};
use serde_json::{Map, Value, json};

/// A replacement that shows what it was asked.
fn shown(name: &str, attribute: &str) -> String {
    format!("{attribute} in [\"{name}-member\"]")
}

#[rstest]
#[case::one_term(
    r#"targetingKey in segment("s")"#,
    Ok(r#"(targetingKey in ["s-member"])"#)
)]
#[case::under_not(
    r#"not (targetingKey in segment("s"))"#,
    Ok(r#"not ((targetingKey in ["s-member"]))"#)
)]
#[case::two_terms(
    r#"targetingKey in segment("a") or email in segment("b") and age gt 3"#,
    Ok(r#"(targetingKey in ["a-member"]) or (email in ["b-member"]) and age gt 3"#)
)]
#[case::blanks(
    "age  gt   3  and\ttargetingKey in segment(\"s\")",
    Ok(r#"age gt 3 and (targetingKey in ["s-member"])"#)
)]
#[case::a_nested_attribute(r#"user.email in segment("s")"#, Ok(r#"(user.email in ["s-member"])"#))]
#[case::no_term_the_text_as_written("age  gt   3", Ok("age  gt   3"))]
// a rule that does not parse asks for nothing; `true`: the error of an empty rule
#[case::a_dangling_and(r#"a in segment("s") and"#, Err(false))]
#[case::an_empty_segment_name(r#"a in segment("")"#, Err(false))]
#[case::a_name_without_quotes("a in segment(s)", Err(false))]
#[case::an_empty_rule("", Err(true))]
#[case::over_the_byte_limit(&format!(r#"a in segment("s") and b eq "{}""#, "x".repeat(MAX_QUERY_BYTES)), Err(false))]
fn inline_segments(#[case] rule: &str, #[case] want: Result<&str, bool>) {
    let mut asked = false;
    let got = semaffore_rules::inline_segments(rule, |name, attribute| {
        asked = true;
        Ok::<_, ()>(shown(name, attribute))
    });
    match want {
        Ok(text) => assert_eq!(got.as_deref(), Ok(text)),
        Err(empty) => {
            assert!(
                matches!(&got, Err(InlineError::Parse(error)) if (*error == ParseError::Empty) == empty),
                "{got:?}"
            );
            assert!(!asked);
        }
    }
}

#[rstest]
#[case::alice("alice", true)]
#[case::a_space("a b", true)]
#[case::an_apostrophe("O'Neil", true)]
#[case::a_no_break_space("a\u{a0}b", true)]
#[case::an_ideographic_space("a\u{3000}b", true)]
#[case::a_combining_accent("e\u{301}", true)]
#[case::an_emoji("\u{1f600}", true)]
#[case::leading_zeros("007", true)]
#[case::a_dash("-", true)]
#[case::a_number_with_a_dot("1.", true)]
#[case::an_open_exponent("1e", true)]
#[case::an_open_signed_exponent("1e+", true)]
#[case::a_plus_sign("+1", true)]
#[case::a_hex_number("0x1", true)]
#[case::empty("", false)]
#[case::a_quote("a\"b", false)]
#[case::a_backslash("a\\b", false)]
#[case::a_line_feed("a\nb", false)]
#[case::a_delete_control("a\u{7f}", false)]
#[case::a_next_line_control("a\u{85}b", false)]
#[case::a_soft_hyphen("a\u{ad}b", false)]
#[case::a_zero_width_space("a\u{200b}b", false)]
#[case::a_line_separator("a\u{2028}b", false)]
#[case::a_replacement_character("a\u{fffd}b", false)]
#[case::a_private_use_character("\u{e000}", false)]
#[case::zero("0", false)]
#[case::a_negative_number("-5", false)]
#[case::a_fraction("1.50", false)]
#[case::an_exponent("4E+1", false)]
#[case::a_negative_fraction_with_exponent("-0.1e-7", false)]
fn is_writable(#[case] id: &str, #[case] want: bool) {
    assert_eq!(semaffore_rules::is_writable(id), want);
    assert_eq!(MemberList::new([id]).is_ok(), want || id.is_empty());
}

#[rstest]
#[case::the_empty_id_is_left_out(&["b", "", "a"], r#"uid in ["a","b"]"#)]
#[case::not_ascii_sorts_last(&["\u{e9}", "z"], "uid in [\"z\",\"\u{e9}\"]")]
#[case::only_the_empty_id(&[""], "uid pr and not (uid pr)")]
#[case::no_ids(&[], "uid pr and not (uid pr)")]
fn new(#[case] ids: &[&str], #[case] want: &str) -> Result<(), NotWritable> {
    let list = MemberList::new(ids.iter().copied())?;
    assert_eq!(list.query("uid"), want);
    assert_eq!(list.size("uid"), want.len().saturating_add(2));
    assert!(!format!("{list:?}").contains('z'));
    Ok(())
}

struct Members(HashMap<&'static str, Vec<&'static str>>);

impl SegmentLookup for Members {
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        let member = subject
            .and_then(Value::as_str)
            .is_some_and(|id| self.0[segment].contains(&id));
        SegmentAnswer {
            state: if member {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            },
            status: SegmentStatus::Healthy,
        }
    }
}

#[rstest]
#[case::a_member(r#"uid in segment("s")"#)]
#[case::the_empty_segment(r#"uid in segment("none")"#)]
#[case::not_a_member(r#"not (uid in segment("s"))"#)]
#[case::not_the_empty_segment_and(r#"not (uid in segment("none")) and plan eq "p""#)]
#[case::and_before_or(r#"plan eq "p" and uid in segment("s") or not (uid pr)"#)]
// the shapes over several lines that the parser takes
#[case::a_line_feed_after("uid in segment(\"s\")\n")]
#[case::lines_after_or("uid in segment(\"s\") or \nplan eq \"q\"\n")]
#[case::a_term_over_lines("uid in \nsegment( \n\"s\" \n) \n")]
#[case::tabs_and_carriage_returns("plan eq \"p\"\tand \r\nuid in segment(\"s\")\r\n")]
fn a_written_rule_answers_as_the_segment_does(
    #[case] rule: &str,
    #[values(
        None,
        Some(Value::Null),
        Some(json!("alice")),
        Some(json!("ALICE")),
        Some(json!("a b")),
        Some(json!("\u{e9}")),
        Some(json!("")),
        Some(json!(7)),
        Some(json!(1.5)),
        Some(json!(true)),
        Some(json!(["alice"])),
        Some(json!({"alice": 1}))
    )]
    value: Option<Value>,
) {
    let members = Members(
        [
            ("s", vec!["alice", "a b", "007", "\u{e9}"]),
            ("none", vec![]),
        ]
        .into(),
    );
    let written = semaffore_rules::inline_segments(rule, |name, attribute| {
        MemberList::new(members.0[name].iter().copied()).map(|list| list.query(attribute))
    })
    .expect("the members are writable");
    let written = Query::parse(&written).expect("a written rule parses");
    let asked = Query::parse(rule).expect("the rule parses");
    let mut map = Map::new();
    map.insert("plan".to_owned(), json!("p"));
    map.extend(value.map(|value| ("uid".to_owned(), value)));
    let ctx = EvalContext::new(&map, "key", false);
    let want = asked.evaluate(&ctx, &members);
    assert!(matches!(want, Ok(Match::Yes | Match::No)));
    assert_eq!(written.evaluate(&ctx, &NoSegments), want);
}

#[rstest]
#[case::two_members(&["bob", "alice"], "email", r#"email in ["alice","bob"]"#)]
#[case::one_member(&["a"], "uid", r#"uid in ["a"]"#)]
fn query(#[case] ids: &[&str], #[case] attribute: &str, #[case] want: &str) {
    let list = MemberList::new(ids.iter().copied()).unwrap();
    assert_eq!(list.query(attribute), want);
}

#[rstest]
#[case::two_members(&["bob", "alice"], "email", r#"(email in ["alice","bob"])"#)]
#[case::one_member(&["a"], "uid", r#"(uid in ["a"])"#)]
fn size(#[case] ids: &[&str], #[case] attribute: &str, #[case] want: &str) {
    let list = MemberList::new(ids.iter().copied()).unwrap();
    assert_eq!(list.size(attribute), want.len());
}
