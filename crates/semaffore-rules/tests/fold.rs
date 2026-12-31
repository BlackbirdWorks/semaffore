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
