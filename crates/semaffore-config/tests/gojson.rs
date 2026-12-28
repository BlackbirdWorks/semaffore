//! The bytes of the answers are the bytes of Go's `encoding/json` (rows of issue 51; the `ETag` hashes them).

use rstest::rstest;
use semaffore_config::gojson::to_vec;
use serde_json::Value;

#[rstest]
#[case::integral_float("100.0", "100")]
#[case::list_with_an_integral_float(r#"[3, 1.0, "z"]"#, r#"[3,1,"z"]"#)]
#[case::object_member(
    "{\"k\": 1.0, \"a\": \"\u{e9}<\"}",
    "{\"a\":\"\u{e9}\\u003c\",\"k\":1}"
)]
#[case::html_and_line_separators(
    "\"al\\\"pha\\n\u{e9}<>&\\u2028x\\u2029\"",
    "\"al\\\"pha\\n\u{e9}\\u003c\\u003e\\u0026\\u2028x\\u2029\""
)]
#[case::fraction("1.5", "1.5")]
#[case::negative_zero("-0.0", "-0")]
#[case::zero("0.0", "0")]
#[case::integer_stays("9007199254740993", "9007199254740993")]
#[case::float_past_2_53("9007199254740993.0", "9007199254740992")]
#[case::ten_to_the_20_has_no_exponent("1e20", "100000000000000000000")]
#[case::ten_to_the_21_has_the_exponent("1e21", "1e+21")]
#[case::a_large_fraction("1.5e300", "1.5e+300")]
#[case::ten_to_the_minus_6_has_no_exponent("1e-6", "0.000001")]
#[case::ten_to_the_minus_7_has_the_exponent("1e-7", "1e-7")]
#[case::negative_small("-2.5e-10", "-2.5e-10")]
#[case::shortest_digits("0.1", "0.1")]
#[case::control_characters(r#""\u0001\t\b\f""#, r#""\u0001\t\b\f""#)]
fn encodes_as_go_does(#[case] json: &str, #[case] want: &str) {
    let value: Value = serde_json::from_str(json).unwrap();
    let got = String::from_utf8(to_vec(&value).unwrap()).unwrap();
    assert_eq!(got, want);
}

/// The bytes that lead the line separators lead other signs too: those stay, and so does text with nothing to escape.
#[rstest]
#[case::an_accented_letter("plain \u{e9}")]
#[case::signs_led_by_the_same_bytes("\u{20ac} 5 \u{2030}")]
fn text_with_nothing_to_escape_is_written_as_it_is(#[case] text: &str) {
    let got = String::from_utf8(to_vec(&Value::from(text)).unwrap()).unwrap();
    assert_eq!(got, format!("\"{text}\""));
}
