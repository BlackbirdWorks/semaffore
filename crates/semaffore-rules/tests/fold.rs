//! Case-insensitive string operators lower-case rune by rune, as Go's `strings.ToLower` (rows of issue 49).

use semaffore_rules::{
    EvalContext, Folds, Match, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus, Subject, subject_ref,
};
use serde_json::{Map, Value, json};

#[test]
fn folds_per_character_as_go_does() {
    struct Case {
        name: &'static str,
        rule: &'static str,
        x: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "eq, dotted capital I in the context",
            rule: r#"x eq "i""#,
            x: "\u{130}",
            want: true,
        },
        Case {
            name: "eq, dotted capital I in the rule",
            rule: "x eq \"\u{130}\"",
            x: "i",
            want: true,
        },
        Case {
            name: "ne",
            rule: r#"x ne "i""#,
            x: "\u{130}",
            want: false,
        },
        Case {
            name: "co",
            rule: r#"x co "i""#,
            x: "a\u{130}b",
            want: true,
        },
        Case {
            name: "sw",
            rule: r#"x sw "i""#,
            x: "\u{130}x",
            want: true,
        },
        Case {
            name: "ew",
            rule: r#"x ew "i""#,
            x: "x\u{130}",
            want: true,
        },
        Case {
            name: "in is case sensitive",
            rule: r#"x in ["i"]"#,
            x: "\u{130}",
            want: false,
        },
        Case {
            name: "capital sigma is always sigma",
            rule: "x eq \"\u{3b1}\u{3c2}\"",
            x: "\u{391}\u{3a3}",
            want: false,
        },
        Case {
            name: "capital sigma folds to sigma",
            rule: "x eq \"\u{3b1}\u{3c3}\"",
            x: "\u{391}\u{3a3}",
            want: true,
        },
        Case {
            name: "kelvin sign",
            rule: r#"x eq "k""#,
            x: "\u{212a}",
            want: true,
        },
        Case {
            name: "ascii capitals in the context",
            rule: r#"x ew "@corp.example""#,
            x: "Seven@CORP.Example",
            want: true,
        },
        Case {
            name: "ascii capitals in the rule",
            rule: r#"x eq "PRO""#,
            x: "pro",
            want: true,
        },
        Case {
            name: "ascii in lower case",
            rule: r#"x sw "pro""#,
            x: "professional",
            want: true,
        },
    ];
    for case in cases {
        let attrs: Map<String, Value> = json!({"x": case.x})
            .as_object()
            .cloned()
            .unwrap_or_default();
        let ctx = EvalContext::new(&attrs, "", false);
        let got = Query::parse(case.rule).unwrap().matches(&ctx);
        assert_eq!(got, Ok(case.want), "{}", case.name);
    }
}

#[test]
fn several_terms_that_read_one_attribute_fold_it_alike() {
    struct Case {
        name: &'static str,
        rule: &'static str,
        x: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "upper case, all terms hold",
            rule: r#"x sw "ab" and x co "bc" and x ew "cd" and x eq "abcd""#,
            x: "ABcD",
            want: true,
        },
        Case {
            name: "upper case, only the last term holds",
            rule: r#"x eq "zz" or x co "zz" or x ew "cd""#,
            x: "ABcD",
            want: true,
        },
        Case {
            name: "two attributes keep their own forms",
            rule: "x eq \"i\" and y eq \"b\" and x co \"i\"",
            x: "\u{130}",
            want: true,
        },
    ];
    for case in cases {
        let mut attributes = Map::new();
        attributes.insert("x".to_owned(), json!(case.x));
        attributes.insert("y".to_owned(), Value::from("B"));
        let ctx = EvalContext::new(&attributes, "user", false);
        let query = Query::parse(case.rule).unwrap_or_else(|e| panic!("{}: {e}", case.name));
        assert_eq!(query.matches(&ctx), Ok(case.want), "{}", case.name);
    }
}

#[test]
fn queries_that_share_their_folds_answer_as_each_alone() {
    let mut attributes = Map::new();
    attributes.insert("x".to_owned(), json!("ABcD"));
    attributes.insert("y".to_owned(), json!("lower"));
    attributes.insert("z".to_owned(), json!("OTHER"));
    let ctx = EvalContext::new(&attributes, "User", false);
    let mut folds = Folds::default();
    let got: Vec<bool> = [
        r#"x eq "abcd""#,
        r#"x sw "ab" and y eq "lower""#,
        r#"targetingKey eq "user""#,
        r#"x co "zz""#,
        r#"z eq "other" and x ew "cd""#,
        r#"z eq "abcd""#,
    ]
    .iter()
    .filter_map(|rule| Query::parse(rule).ok())
    .map(|query| query.evaluate_in(&ctx, &NoSegments, &mut folds).result == Ok(Match::Yes))
    .collect();
    assert_eq!(got, [true, true, true, false, true, false]);
}

/// Counts the questions; `a` is a member, and the store failed for `b`.
#[derive(Default)]
struct Counted(std::cell::RefCell<Vec<String>>);

impl SegmentLookup for Counted {
    fn answer(&self, segment: &str, _subject: Option<&Value>) -> SegmentAnswer {
        self.0.borrow_mut().push(segment.to_owned());
        SegmentAnswer {
            state: if segment == "a" {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            },
            status: if segment == "b" {
                SegmentStatus::StoreError
            } else {
                SegmentStatus::Healthy
            },
        }
    }
}

#[test]
fn each_segment_term_is_asked_once_and_the_status_is_of_all_terms() {
    struct Case {
        name: &'static str,
        rule: &'static str,
        asked: &'static [&'static str],
        status: Option<SegmentStatus>,
    }
    let cases = [
        Case {
            name: "both needed",
            rule: r#"key in segment("a") and key in segment("b")"#,
            asked: &["a", "b"],
            status: Some(SegmentStatus::StoreError),
        },
        Case {
            name: "the second is decided without",
            rule: r#"key in segment("a") or key in segment("b")"#,
            asked: &["a", "b"],
            status: Some(SegmentStatus::StoreError),
        },
        Case {
            name: "decided before any term",
            rule: r#"x eq "no" and key in segment("b")"#,
            asked: &[],
            status: None,
        },
    ];
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "user", false);
    for case in cases {
        let query = Query::parse(case.rule).unwrap_or_else(|e| panic!("{}: {e}", case.name));
        let segments = Counted::default();
        let got = query.evaluate_in(&ctx, &segments, &mut Folds::default());
        assert_eq!(*segments.0.borrow(), case.asked, "{}", case.name);
        assert_eq!(got.segment_status, case.status, "{}", case.name);
    }
}

#[test]
fn a_subject_is_borrowed_from_the_context() {
    let mut attributes = Map::new();
    attributes.insert("id".to_owned(), json!("u1"));
    attributes.insert("n".to_owned(), json!(5));
    let key = "user";
    let ctx = EvalContext::new(&attributes, key, true);
    let path = |name: &str| [name.to_owned()];
    let same = |name: &str, text: &str| matches!(subject_ref(&ctx, &path(name)), Some(Subject::Text(of)) if std::ptr::eq(of, text));
    assert!(same("targetingKey", key));
    assert!(
        attributes
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|text| same("id", text))
    );
    assert_eq!(
        subject_ref(&ctx, &path("anonymous")),
        Some(Subject::Flag(true))
    );
    assert_eq!(
        subject_ref(&ctx, &path("n")),
        attributes.get("n").map(Subject::Json)
    );
    assert_eq!(subject_ref(&ctx, &path("none")), None);
}
