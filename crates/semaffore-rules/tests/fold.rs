//! Case-insensitive string operators lower-case rune by rune, as Go's `strings.ToLower` (rows of issue 49).

use rstest::rstest;
use semaffore_rules::{
    EvalContext, Folds, Match, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus, Subject, subject_ref,
};
use serde_json::{Map, Value, json};

#[rstest]
#[case::eq_dotted_capital_i_in_the_context(r#"x eq "i""#, "\u{130}", true)]
#[case::eq_dotted_capital_i_in_the_rule("x eq \"\u{130}\"", "i", true)]
#[case::ne(r#"x ne "i""#, "\u{130}", false)]
#[case::co(r#"x co "i""#, "a\u{130}b", true)]
#[case::sw(r#"x sw "i""#, "\u{130}x", true)]
#[case::ew(r#"x ew "i""#, "x\u{130}", true)]
#[case::in_is_case_sensitive(r#"x in ["i"]"#, "\u{130}", false)]
#[case::capital_sigma_is_always_sigma("x eq \"\u{3b1}\u{3c2}\"", "\u{391}\u{3a3}", false)]
#[case::capital_sigma_folds_to_sigma("x eq \"\u{3b1}\u{3c3}\"", "\u{391}\u{3a3}", true)]
#[case::kelvin_sign(r#"x eq "k""#, "\u{212a}", true)]
#[case::ascii_capitals_in_the_context(r#"x ew "@corp.example""#, "Seven@CORP.Example", true)]
#[case::ascii_capitals_in_the_rule(r#"x eq "PRO""#, "pro", true)]
#[case::ascii_in_lower_case(r#"x sw "pro""#, "professional", true)]
fn folds_per_character_as_go_does(#[case] rule: &str, #[case] x: &str, #[case] want: bool) {
    let attrs: Map<String, Value> = json!({"x": x}).as_object().cloned().unwrap_or_default();
    let ctx = EvalContext::new(&attrs, "", false);
    let got = Query::parse(rule).unwrap().matches(&ctx);
    assert_eq!(got, Ok(want));
}

#[rstest]
#[case::upper_case_all_terms_hold(
    r#"x sw "ab" and x co "bc" and x ew "cd" and x eq "abcd""#,
    "ABcD",
    true
)]
#[case::upper_case_only_the_last_term_holds(r#"x eq "zz" or x co "zz" or x ew "cd""#, "ABcD", true)]
#[case::two_attributes_keep_their_own_forms(
    "x eq \"i\" and y eq \"b\" and x co \"i\"",
    "\u{130}",
    true
)]
fn several_terms_that_read_one_attribute_fold_it_alike(
    #[case] rule: &str,
    #[case] x: &str,
    #[case] want: bool,
) {
    let mut attributes = Map::new();
    attributes.insert("x".to_owned(), json!(x));
    attributes.insert("y".to_owned(), Value::from("B"));
    let ctx = EvalContext::new(&attributes, "user", false);
    let query = Query::parse(rule).unwrap();
    assert_eq!(query.matches(&ctx), Ok(want));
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

#[rstest]
#[case::both_needed(r#"key in segment("a") and key in segment("b")"#, &["a", "b"], Some(SegmentStatus::StoreError))]
#[case::the_second_is_decided_without(r#"key in segment("a") or key in segment("b")"#, &["a", "b"], Some(SegmentStatus::StoreError))]
#[case::decided_before_any_term(r#"x eq "no" and key in segment("b")"#, &[], None)]
fn each_segment_term_is_asked_once_and_the_status_is_of_all_terms(
    #[case] rule: &str,
    #[case] asked: &[&str],
    #[case] status: Option<SegmentStatus>,
) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "user", false);
    let query = Query::parse(rule).unwrap();
    let segments = Counted::default();
    let got = query.evaluate_in(&ctx, &segments, &mut Folds::default());
    assert_eq!(*segments.0.borrow(), asked);
    assert_eq!(got.segment_status, status);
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
