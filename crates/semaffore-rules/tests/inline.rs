//! Segments written into a rule (semaphore `parser/inline_test.go`, `flagdef/inline_segments_test.go`).

#![cfg(test)]

use std::collections::HashMap;

use semaffore_rules::limits::MAX_QUERY_BYTES;
use semaffore_rules::{
    EvalContext, InlineError, Match, MemberList, NoSegments, NotWritable, ParseError, Query,
    SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus, inline_segments, is_writable,
};
use serde_json::{Map, Value, json};

/// A replacement that shows what it was asked.
fn shown(name: &str, attribute: &str) -> String {
    format!("{attribute} in [\"{name}-member\"]")
}

#[test]
fn the_terms_are_replaced_by_position() {
    struct Row {
        name: &'static str,
        rule: &'static str,
        want: &'static str,
    }
    for row in [
        Row {
            name: "one term",
            rule: r#"targetingKey in segment("s")"#,
            want: r#"(targetingKey in ["s-member"])"#,
        },
        Row {
            name: "under not",
            rule: r#"not (targetingKey in segment("s"))"#,
            want: r#"not ((targetingKey in ["s-member"]))"#,
        },
        Row {
            name: "two terms",
            rule: r#"targetingKey in segment("a") or email in segment("b") and age gt 3"#,
            want: r#"(targetingKey in ["a-member"]) or (email in ["b-member"]) and age gt 3"#,
        },
        Row {
            name: "blanks",
            rule: "age  gt   3  and\ttargetingKey in segment(\"s\")",
            want: r#"age gt 3 and (targetingKey in ["s-member"])"#,
        },
        Row {
            name: "a nested attribute",
            rule: r#"user.email in segment("s")"#,
            want: r#"(user.email in ["s-member"])"#,
        },
        Row {
            name: "no term, the text as written",
            rule: "age  gt   3",
            want: "age  gt   3",
        },
    ] {
        let got = inline_segments(row.rule, |name, attribute| {
            Ok::<_, ()>(shown(name, attribute))
        });
        assert_eq!(got.as_deref(), Ok(row.want), "{}", row.name);
    }
}

#[test]
fn a_rule_that_does_not_parse_asks_for_nothing() {
    let over = format!(
        r#"a in segment("s") and b eq "{}""#,
        "x".repeat(MAX_QUERY_BYTES)
    );
    for rule in [
        r#"a in segment("s") and"#,
        r#"a in segment("")"#,
        "a in segment(s)",
        "",
        &over,
    ] {
        let mut asked = 0;
        let got = inline_segments(rule, |_, _| {
            asked += 1;
            Ok::<_, ()>(String::new())
        });
        assert!(matches!(got, Err(InlineError::Parse(_))));
        assert_eq!(asked, 0);
    }
    assert_eq!(
        inline_segments("", |_, _| Err(())),
        Err(InlineError::Parse(ParseError::Empty))
    );
}

#[test]
fn only_a_member_that_keeps_its_meaning_is_writable() {
    for (id, want) in [
        ("alice", true),
        ("O'Neil", true),
        ("a b", true),
        ("a\u{a0}b", true),
        ("a\u{3000}b", true),
        ("e\u{301}", true),
        ("\u{1f600}", true),
        ("007", true),
        ("-", true),
        ("1.", true),
        ("1e", true),
        ("1e+", true),
        ("+1", true),
        ("0x1", true),
        ("", false),
        ("a\"b", false),
        ("a\\b", false),
        ("a\nb", false),
        ("a\u{7f}", false),
        ("a\u{85}b", false),
        ("a\u{ad}b", false),
        ("a\u{200b}b", false),
        ("a\u{2028}b", false),
        ("a\u{fffd}b", false),
        ("\u{e000}", false),
        ("0", false),
        ("-5", false),
        ("1.50", false),
        ("4E+1", false),
        ("-0.1e-7", false),
    ] {
        assert_eq!(is_writable(id), want, "{id:?}");
        assert_eq!(
            MemberList::new([id]).is_ok(),
            want || id.is_empty(),
            "{id:?}"
        );
    }
}

#[test]
fn a_list_is_sorted_and_tells_its_size() -> Result<(), NotWritable> {
    let rows: [(&[&str], &str); 4] = [
        (&["b", "", "a"], r#"uid in ["a","b"]"#),
        (&["\u{e9}", "z"], "uid in [\"z\",\"\u{e9}\"]"),
        (&[""], "uid pr and not (uid pr)"),
        (&[], "uid pr and not (uid pr)"),
    ];
    for (ids, want) in rows {
        let list = MemberList::new(ids.iter().copied())?;
        assert_eq!(list.query("uid"), want);
        assert_eq!(list.size("uid"), want.len() + 2, "{want}");
        assert!(!format!("{list:?}").contains('z'));
    }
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

#[test]
fn a_written_rule_answers_as_the_segment_does() {
    let members = Members(
        [
            ("s", vec!["alice", "a b", "007", "\u{e9}"]),
            ("none", vec![]),
        ]
        .into(),
    );
    for rule in [
        r#"uid in segment("s")"#,
        r#"uid in segment("none")"#,
        r#"not (uid in segment("s"))"#,
        r#"not (uid in segment("none")) and plan eq "p""#,
        r#"plan eq "p" and uid in segment("s") or not (uid pr)"#,
        // the shapes over several lines that the parser takes
        "uid in segment(\"s\")\n",
        "uid in segment(\"s\") or \nplan eq \"q\"\n",
        "uid in \nsegment( \n\"s\" \n) \n",
        "plan eq \"p\"\tand \r\nuid in segment(\"s\")\r\n",
    ] {
        let written = inline_segments(rule, |name, attribute| {
            MemberList::new(members.0[name].iter().copied()).map(|list| list.query(attribute))
        })
        .expect("the members are writable");
        let written = Query::parse(&written).expect("a written rule parses");
        let asked = Query::parse(rule).expect("the rule parses");
        for (at, value) in [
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
            Some(json!({"alice": 1})),
        ]
        .into_iter()
        .enumerate()
        {
            let mut map = Map::new();
            map.insert("plan".to_owned(), json!("p"));
            map.extend(value.map(|value| ("uid".to_owned(), value)));
            let ctx = EvalContext::new(&map, "key", false);
            let want = asked.evaluate(&ctx, &members);
            assert!(
                matches!(want, Ok(Match::Yes | Match::No)),
                "{rule}, value {at}"
            );
            assert_eq!(
                written.evaluate(&ctx, &NoSegments),
                want,
                "{rule}, value {at}"
            );
        }
    }
}
