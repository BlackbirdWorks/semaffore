//! A whole number past 64 bits in a YAML flag file is the nearest float and does not refuse the file. The wanted texts
//! are what semaphore v1.17.0 writes for the same value.

use rstest::rstest;
use semaffore_config::{Flags, gojson};

fn served(flags: &Flags, key: &str) -> String {
    String::from_utf8(gojson::to_vec(&flags.0[key]).unwrap()).unwrap()
}

#[rstest]
#[case::just_past_u64("18446744073709551616", "18446744073709552000")]
#[case::thirty_digits("123456789012345678901234567890", "1.2345678901234568e+29")]
#[case::negative_twenty_digits("-12345678901234567890", "-12345678901234567000")]
#[case::just_below_i64("-9223372036854775809", "-9223372036854776000")]
#[case::plus_sign("+18446744073709551616", "18446744073709552000")]
#[case::underscores("18_446_744_073_709_551_616", "18446744073709552000")]
// semaphore serves the text of a radix number this wide; the library gives it as a number, not told apart from a
// decimal one
#[case::hexadecimal("0xFFFFFFFFFFFFFFFFFF", "4.722366482869645e+21")]
fn a_wide_whole_variation_is_a_float_and_the_other_flag_is_served(
    #[case] written: &str,
    #[case] number: &str,
) {
    let text = format!(
        "f: {{variations: {{a: {written}}}, defaultRule: {{variation: a}}}}\n\
         n: {{variations: {{a: 1}}}}\n"
    );
    let (flags, _) = Flags::from_yaml_noting(&text).unwrap();
    assert_eq!(
        (served(&flags, "f"), served(&flags, "n")),
        (
            format!(r#"{{"variations":{{"a":{number}}},"defaultRule":{{"variation":"a"}}}}"#),
            r#"{"variations":{"a":1}}"#.to_owned()
        )
    );
}

#[rstest]
#[case::inside_a_variation(
    "f: {variations: {a: {x: [123456789012345678901234567890, 9223372036854775808]}}}",
    r#"{"variations":{"a":{"x":[1.2345678901234568e+29,9223372036854775808]}}}"#
)]
#[case::metadata(
    "f: {metadata: {id: 123456789012345678901234567890, max: 18446744073709551615}}",
    r#"{"metadata":{"id":1.2345678901234568e+29,"max":18446744073709551615}}"#
)]
#[case::scheduled_step(
    "f: {scheduledRollout: [{variations: {a: 18446744073709551616}, metadata: {b: -12345678901234567890}}]}",
    r#"{"scheduledRollout":[{"variations":{"a":18446744073709552000},"metadata":{"b":-12345678901234567000}}]}"#
)]
#[case::alias(
    "f: {metadata: {a: &id 18446744073709551616, b: *id}}",
    r#"{"metadata":{"a":18446744073709552000,"b":18446744073709552000}}"#
)]
fn a_wide_whole_number_inside_user_data_is_a_float(#[case] text: &str, #[case] want: &str) {
    let (flags, _) = Flags::from_yaml_noting(text).unwrap();
    assert_eq!(served(&flags, "f"), want);
}
