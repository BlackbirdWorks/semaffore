//! The bytes of the answers are the bytes of Go's `encoding/json` (rows of issue 51; the `ETag` hashes them).

#![cfg(test)]

use rstest::rstest;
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
// the bytes that lead the line separators lead other signs too: those stay, and so does text with nothing to escape
#[case::an_accented_letter("\"plain \u{e9}\"", "\"plain \u{e9}\"")]
#[case::signs_led_by_the_same_bytes("\"\u{20ac} 5 \u{2030}\"", "\"\u{20ac} 5 \u{2030}\"")]
fn to_vec(#[case] json: &str, #[case] want: &str) {
    let value: Value = serde_json::from_str(json).unwrap();
    let got = String::from_utf8(semaffore_config::gojson::to_vec(&value).unwrap()).unwrap();
    assert_eq!(got, want);
}

/// A list in an object, and a map whose keys are no strings, which has no JSON.
#[rstest]
#[case::no_room_to_start_with(0, Ok(r#"{"a":null,"b":[1,"\u003c"]}"#))]
#[case::too_little(1, Ok(r#"{"a":null,"b":[1,"\u003c"]}"#))]
#[case::more_than_needed(4096, Ok(r#"{"a":null,"b":[1,"\u003c"]}"#))]
#[case::a_key_that_is_no_string(16, Err(()))]
fn to_vec_sized(#[case] capacity: usize, #[case] want: Result<&str, ()>) {
    let got = if want.is_ok() {
        let value = serde_json::json!({"b": [1.0, "<"], "a": null});
        semaffore_config::gojson::to_vec_sized(&value, capacity)
    } else {
        let value = std::collections::BTreeMap::from([((1, 2), 3)]);
        semaffore_config::gojson::to_vec_sized(&value, capacity)
    };
    let got = got.map(|bytes| String::from_utf8(bytes).unwrap());
    assert_eq!(got.as_deref().map_err(|_| ()), want);
}

// numbers at the ends of the forms, with long or exponent texts; the wanted texts are Go's
#[rstest]
#[case::the_largest(f64::MAX, "1.7976931348623157e+308")]
#[case::the_most_negative(f64::MIN, "-1.7976931348623157e+308")]
#[case::the_smallest_subnormal(5e-324, "5e-324")]
#[case::the_longest_with_an_exponent(-f64::MIN_POSITIVE, "-2.2250738585072014e-308")]
#[case::negative_ten_to_the_21(-1e21, "-1e+21")]
#[case::the_last_without_an_exponent(999_999_999_999_999_900_000.0, "999999999999999900000")]
#[case::the_longest_small_without_an_exponent(-0.000_001_234_567_890_123_456_7, "-0.0000012345678901234567")]
#[case::a_negative_exponent_of_three_digits(1e-100, "1e-100")]
fn to_vec_of_a_float(#[case] value: f64, #[case] want: &str) {
    let got = String::from_utf8(semaffore_config::gojson::to_vec(&value).unwrap()).unwrap();
    assert_eq!(got, want);
}

#[rstest]
#[case::plain_ascii("hello-world_123", r#""hello-world_123""#)]
#[case::empty("", r#""""#)]
#[case::quotes_and_backslash("a\"b\\c", r#""a\"b\\c""#)]
#[case::control_chars("\u{0001}\t\n\r", r#""\u0001\t\n\r""#)]
#[case::html_bytes("<a>&b", r#""\u003ca\u003e\u0026b""#)]
#[case::line_separators("x\u{2028}y\u{2029}z", r#""x\u2028y\u2029z""#)]
#[case::utf8_non_separator("plain \u{e9} \u{20ac}", "\"plain \u{e9} \u{20ac}\"")]
fn to_vec_of_a_text(#[case] text: &str, #[case] want: &str) {
    let got = String::from_utf8(semaffore_config::gojson::to_vec(&text).unwrap()).unwrap();
    assert_eq!(got, want);
}

#[rstest]
#[case::null("null", "null")]
#[case::bool_true("true", "true")]
#[case::bool_false("false", "false")]
#[case::negative_int("-42", "-42")]
#[case::large_uint("18446744073709551615", "18446744073709551615")]
#[case::integral_float("100.0", "100")]
#[case::negative_zero("-0.0", "-0")]
#[case::a_fraction("1.25", "1.25")]
#[case::scientific_large("1.5e30", "1.5e+30")]
#[case::scientific_small("1e-7", "1e-7")]
#[case::text_escaped("\"<>&\u{2028}\"", r#""\u003c\u003e\u0026\u2028""#)]
#[case::array("[1.0,\"<\",true,null]", r#"[1,"\u003c",true,null]"#)]
#[case::object("{\"z\":1.0,\"a\":\"\u{2029}\"}", r#"{"a":"\u2029","z":1}"#)]
fn to_vec_of_a_value(#[case] json: &str, #[case] want: &str) {
    let value: Value = serde_json::from_str(json).unwrap();
    let got = String::from_utf8(semaffore_config::gojson::to_vec(&value).unwrap()).unwrap();
    assert_eq!(got, want);
}
