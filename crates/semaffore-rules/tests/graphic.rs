//! The printable characters and Go's quoting.

use rstest::rstest;

#[rstest]
#[case::a_blank(' ', true)]
#[case::a_combining_mark('\u{301}', true)]
#[case::a_no_break_space('\u{a0}', false)]
#[case::a_zero_width_space('\u{200b}', false)]
#[case::a_control('\u{1}', false)]
fn is_printed(#[case] given: char, #[case] want: bool) {
    assert_eq!(semaffore_rules::is_printed(given), want);
}

#[rstest]
#[case::plain("a b", r#""a b""#)]
#[case::controls_and_unprintable("a\u{1}\u{a0}", r#""a\x01\u00a0""#)]
#[case::a_quote("\"", r#""\"""#)]
#[case::empty("", r#""""#)]
fn go_quoted(#[case] text: &str, #[case] want: &str) {
    assert_eq!(semaffore_rules::go_quoted(text), want);
}
