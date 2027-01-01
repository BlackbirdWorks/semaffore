//! Plain scalars of a variation value, by the rows that semaphore's reader gave. A row that this reader reads otherwise
//! says so in `want`, with Go's answer beside it.

use rstest::rstest;
use semaffore_config::{ConfigError, Flags};
use serde_json::{Value, json};

/// Why a flag file was refused.
#[derive(Debug, PartialEq)]
enum Refusal {
    Yaml,
    Other(String),
}

/// The value of the variation `a` of the flag `f` of `text`.
fn variation_a(text: &str) -> Result<Value, Refusal> {
    let (flags, _) = Flags::from_yaml_noting(text).map_err(|error| match error {
        ConfigError::Yaml(_) => Refusal::Yaml,
        other => Refusal::Other(other.to_string()),
    })?;
    let variations = flags.0.get("f").and_then(|flag| flag.variations());
    let value = variations
        .and_then(|found| found.get("a"))
        .ok_or_else(|| Refusal::Other("no variation a of a flag f".to_owned()))?;
    serde_json::to_value(value).map_err(|error| Refusal::Other(error.to_string()))
}

/// The value of the variation `a`, written as `input` in a YAML flag file.
fn read(input: &str) -> Result<Value, Refusal> {
    variation_a(&format!(
        "f:\n  variations: {{a: {input}}}\n  defaultRule: {{name: d, variation: a}}\n"
    ))
}

#[rstest]
#[case::text_1_000("1_000", Ok(json!(1000)))]
#[case::minus_1_000("-1_000", Ok(json!(-1000)))]
// semaphore: the number 1000.5
#[case::text_1_000_dot_5("1_000.5", Ok(json!("1_000.5")))]
// semaphore: the number 1000
#[case::text_1_0e2("1_0e2", Ok(json!("1_0e2")))]
#[case::plus_plus_1_0("+1_0", Ok(json!(10)))]
#[case::text_0_7("0_7", Ok(json!(7)))]
#[case::text_0x1_0("0x1_0", Ok(json!(16)))]
#[case::text_0b1_1("0b1_1", Ok(json!(3)))]
// semaphore: the number 10
#[case::text_1_0("1__0", Ok(json!("1__0")))]
// semaphore: the number 1
#[case::text_1("1_", Ok(json!("1_")))]
#[case::text_010("010", Ok(json!(8)))]
#[case::minus_010("-010", Ok(json!(-8)))]
#[case::text_007("007", Ok(json!(7)))]
#[case::text_0100("0100", Ok(json!(64)))]
// semaphore: the number 8
#[case::text_08("08", Ok(json!("08")))]
// semaphore: the number 8
#[case::text_0_8("0_8", Ok(json!("0_8")))]
// semaphore: the number 10.55
#[case::text_1_0_dot_5_5("1_0.5_5", Ok(json!("1_0.5_5")))]
// semaphore: the number -8
#[case::minus_08("-08", Ok(json!("-08")))]
#[case::text_09_dot_5("09.5", Ok(json!(9.5)))]
#[case::text_00("00", Ok(json!(0)))]
#[case::text_0_0("0_0", Ok(json!(0)))]
#[case::text_0o1_7("0o1_7", Ok(json!(15)))]
#[case::minus_0b1_1("-0b1_1", Ok(json!(-3)))]
#[case::minus_0o1_0("-0o1_0", Ok(json!(-8)))]
// semaphore: refuses the file (a date)
#[case::text_2001_01_01("2001-01-01", Ok(json!("2001-01-01")))]
// semaphore: refuses the file (a date)
#[case::text_2001_1_1("2001-1-1", Ok(json!("2001-1-1")))]
// semaphore: refuses the file (a date)
#[case::date_time_utc("2001-01-01T00:00:00Z", Ok(json!("2001-01-01T00:00:00Z")))]
// semaphore: refuses the file (a date)
#[case::text_2001_01_01t00_00_00_plus_02_00("2001-01-01T00:00:00+02:00", Ok(json!("2001-01-01T00:00:00+02:00")))]
// semaphore: refuses the file (a date)
#[case::text_2001_01_01_00_00_00("2001-01-01 00:00:00", Ok(json!("2001-01-01 00:00:00")))]
// semaphore: refuses the file (a date)
#[case::text_2001_01_01t1_2_3_dot_5z("2001-01-01T1:2:3.5Z", Ok(json!("2001-01-01T1:2:3.5Z")))]
// semaphore: refuses the file (a date)
#[case::text_2001_01_01_1_2_3("2001-01-01 1:2:3", Ok(json!("2001-01-01 1:2:3")))]
#[case::text_2001_13_45("2001-13-45", Ok(json!("2001-13-45")))]
#[case::text_2001_02_30("2001-02-30", Ok(json!("2001-02-30")))]
#[case::lower_case_t_and_z("2001-01-01t00:00:00z", Ok(json!("2001-01-01t00:00:00z")))]
#[case::text_0x("0x", Ok(json!("0x")))]
#[case::text_1_2("_1", Ok(json!("_1")))]
// semaphore: the text "1e400"
#[case::text_1e400("1e400", Ok(json!(null)))]
#[case::text_12_30_45("12:30:45", Ok(json!("12:30:45")))]
#[case::text_1_30("1:30", Ok(json!("1:30")))]
#[case::text_yes("yes", Ok(json!("yes")))]
#[case::double_quoted_010("\"010\"", Ok(json!("010")))]
#[case::single_quoted_1_000("'1_000'", Ok(json!("1_000")))]
#[case::double_quoted_date("\"2001-01-01\"", Ok(json!("2001-01-01")))]
#[case::text_0x10("0x10", Ok(json!(16)))]
#[case::text_0o17("0o17", Ok(json!(15)))]
#[case::text_0b11("0b11", Ok(json!(3)))]
#[case::minus_0x10("-0x10", Ok(json!(-16)))]
#[case::plus_plus_1("+1", Ok(json!(1)))]
// semaphore: refuses the file
#[case::text_9223372036854775808("9223372036854775808", Ok(json!(9_223_372_036_854_775_808_u64)))]
// semaphore: refuses the file
#[case::text_18446744073709551615("18446744073709551615", Ok(json!(u64::MAX)))]
// semaphore: the float 1.2345678901234568e29
#[case::text_123456789012345678901234567890("123456789012345678901234567890", Err(Refusal::Yaml))]
// semaphore: the float -9.223372036854776e18
#[case::minus_9223372036854775809("-9223372036854775809", Err(Refusal::Yaml))]
#[case::text_1_dot_5e300("1.5e300", Ok(json!(1.5e300)))]
fn a_plain_scalar_is_read(#[case] input: &str, #[case] want: Result<Value, Refusal>) {
    assert_eq!(read(input), want);
}

/// A JSON flag file is read whole by the JSON reader, which takes a whole number past 64 bits as a float.
#[rstest]
#[case::json_file(
    r#"{"f":{"variations":{"a":123456789012345678901234567890},"defaultRule":{"variation":"a"}}}"#,
    Ok(json!(1.234_567_890_123_456_8e29))
)]
#[case::yaml_file(
    "f:\n  variations: {a: 123456789012345678901234567890}\n  defaultRule: {variation: a}\n",
    Err(Refusal::Yaml)
)]
fn a_whole_number_past_64_bits_by_the_kind_of_file(
    #[case] text: &str,
    #[case] want: Result<Value, Refusal>,
) {
    assert_eq!(variation_a(text), want);
}
