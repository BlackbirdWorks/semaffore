//! Case-insensitive string operators lower-case rune by rune, as Go's `strings.ToLower` (rows of issue 49).

use rstest::rstest;
use semaffore_rules::{EvalContext, Subject};
use serde_json::{Map, Value, json};

#[rstest]
#[case::the_targeting_key("targetingKey", Some(Subject::Text("user")))]
#[case::a_text("id", Some(Subject::Text("u1")))]
#[case::the_anonymous_flag("anonymous", Some(Subject::Flag(true)))]
#[case::a_name_that_is_not_there("none", None)]
fn subject_ref(#[case] name: &str, #[case] want: Option<Subject<'static>>) {
    let attributes = subjects_of_the_context();
    let ctx = EvalContext::new(&attributes, "user", true);
    let path = [name.to_owned()];
    assert_eq!(semaffore_rules::subject_ref(&ctx, &path), want);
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
    let same = |name: &str, text: &str| matches!(semaffore_rules::subject_ref(&ctx, &path(name)), Some(Subject::Text(of)) if std::ptr::eq(of, text));
    assert!(same("targetingKey", key));
    assert!(
        attributes
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|text| same("id", text))
    );
    assert_eq!(
        semaffore_rules::subject_ref(&ctx, &path("n")),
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
    assert_eq!(semaffore_rules::subject_of(&ctx, &[name.to_owned()]), want);
}

#[rstest]
#[case::capital('A', 'a')]
#[case::dotted_capital_i('\u{130}', 'i')]
#[case::a_digit('1', '1')]
fn lower_char(#[case] given: char, #[case] want: char) {
    assert_eq!(semaffore_rules::fold::lower_char(given), want);
}

#[rstest]
#[case::mixed("AbC", "abc")]
#[case::capital_sigma_is_never_final("\u{391}\u{3a3}", "\u{3b1}\u{3c3}")]
#[case::empty("", "")]
fn lower(#[case] given: &str, #[case] want: &str) {
    assert_eq!(semaffore_rules::fold::lower(given), want);
}

#[rstest]
#[case::ascii_eq_mixed("Pro", r#"plan eq "pro""#, semaffore_rules::Match::Yes)]
#[case::ascii_ne_mixed("PRO", r#"plan ne "pro""#, semaffore_rules::Match::No)]
#[case::ascii_sw_mixed("AcmeCorp", r#"plan sw "acme""#, semaffore_rules::Match::Yes)]
#[case::ascii_sw_short("ac", r#"plan sw "acme""#, semaffore_rules::Match::No)]
#[case::ascii_ew_mixed(
    "USER@CORP.EXAMPLE",
    r#"plan ew "@corp.example""#,
    semaffore_rules::Match::Yes
)]
#[case::ascii_ew_short("corp", r#"plan ew "@corp.example""#, semaffore_rules::Match::No)]
#[case::ascii_co_mixed("HelloWorld", r#"plan co "lowor""#, semaffore_rules::Match::Yes)]
#[case::ascii_lt_mixed("Beta", r#"plan lt "gamma""#, semaffore_rules::Match::Yes)]
#[case::unicode_dotted_i("\u{130}stanbul", r#"plan eq "istanbul""#, semaffore_rules::Match::Yes)]
#[case::unicode_sigma(
    "\u{391}\u{3a3}",
    "plan eq \"\u{3b1}\u{3c3}\"",
    semaffore_rules::Match::Yes
)]
fn compare_ascii_and_unicode_text(
    #[case] have: &str,
    #[case] rule: &str,
    #[case] want: semaffore_rules::Match,
) {
    let mut attributes = Map::new();
    attributes.insert("plan".to_owned(), json!(have));
    let ctx = EvalContext::new(&attributes, "u", false);
    let mut folds = semaffore_rules::Folds::default();
    let got = semaffore_rules::Query::parse(rule).unwrap().evaluate_in(
        &ctx,
        &semaffore_rules::NoSegments,
        &mut folds,
    );
    assert_eq!(got.result, Ok(want));
}
