//! Case-insensitive string operators lower-case rune by rune, as Go's `strings.ToLower` (rows of issue 49).

use rstest::rstest;
use semaffore_rules::{
    self as rules, EvalContext, Folds, Match, NoSegments, Query, SegmentAnswer, SegmentLookup,
    SegmentState, SegmentStatus, Subject,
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
// several terms that read one attribute fold it alike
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
fn matches_folds_per_character_as_go_does(#[case] rule: &str, #[case] x: &str, #[case] want: bool) {
    let attrs: Map<String, Value> = json!({"x": x, "y": "B"})
        .as_object()
        .cloned()
        .unwrap_or_default();
    let ctx = EvalContext::new(&attrs, "", false);
    let got = Query::parse(rule).unwrap().matches(&ctx);
    assert_eq!(got, Ok(want));
}

#[rstest]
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
fn evaluate_in(#[case] rule: &str, #[case] asked: &[&str], #[case] status: Option<SegmentStatus>) {
    let attributes = Map::new();
    let ctx = EvalContext::new(&attributes, "user", false);
    let query = Query::parse(rule).unwrap();
    let segments = Counted::default();
    let got = query.evaluate_in(&ctx, &segments, &mut Folds::default());
    assert_eq!(*segments.0.borrow(), asked);
    assert_eq!(got.segment_status, status);
}

#[rstest]
#[case::the_targeting_key("targetingKey", Some(Subject::Text("user")))]
#[case::a_text("id", Some(Subject::Text("u1")))]
#[case::the_anonymous_flag("anonymous", Some(Subject::Flag(true)))]
#[case::a_name_that_is_not_there("none", None)]
fn subject_ref(#[case] name: &str, #[case] want: Option<Subject<'static>>) {
    let attributes = subjects_of_the_context();
    let ctx = EvalContext::new(&attributes, "user", true);
    let path = [name.to_owned()];
    assert_eq!(rules::subject_ref(&ctx, &path), want);
}

fn subjects_of_the_context() -> Map<String, Value> {
    Map::from_iter([("id".to_owned(), json!("u1")), ("n".to_owned(), json!(5))])
}

#[rstest]
fn subject_ref_borrows_from_the_context() {
    let attributes = subjects_of_the_context();
    let key = "user";
    let ctx = EvalContext::new(&attributes, key, true);
    let path = |name: &str| [name.to_owned()];
    let same = |name: &str, text: &str| matches!(rules::subject_ref(&ctx, &path(name)), Some(Subject::Text(of)) if std::ptr::eq(of, text));
    assert!(same("targetingKey", key));
    assert!(
        attributes
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|text| same("id", text))
    );
    assert_eq!(
        rules::subject_ref(&ctx, &path("n")),
        attributes.get("n").map(Subject::Json)
    );
}

#[rstest]
#[case::the_targeting_key("targetingKey", Some(json!("user")))]
#[case::a_number("n", Some(json!(5)))]
#[case::a_name_that_is_not_there("none", None)]
fn subject_of(#[case] name: &str, #[case] want: Option<Value>) {
    let attributes = subjects_of_the_context();
    let ctx = EvalContext::new(&attributes, "user", false);
    assert_eq!(rules::subject_of(&ctx, &[name.to_owned()]), want);
}

#[rstest]
#[case::capital('A', 'a')]
#[case::dotted_capital_i('\u{130}', 'i')]
#[case::a_digit('1', '1')]
fn lower_char(#[case] given: char, #[case] want: char) {
    assert_eq!(rules::fold::lower_char(given), want);
}

#[rstest]
#[case::mixed("AbC", "abc")]
#[case::capital_sigma_is_never_final("\u{391}\u{3a3}", "\u{3b1}\u{3c3}")]
#[case::empty("", "")]
fn lower(#[case] given: &str, #[case] want: &str) {
    assert_eq!(rules::fold::lower(given), want);
}
