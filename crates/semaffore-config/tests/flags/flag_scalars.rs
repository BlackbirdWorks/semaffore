//! Plain scalars of a variation read as `gopkg.in/yaml.v3` reads them (rows run through semaphore's reader).

use rstest::rstest;
use semaffore_config::ConfigError;
use yaml_serde::Value;

enum Want {
    Int(i64),
    Float(f64),
    Text(&'static str),
    Refused,
}

use Want::{Float, Int, Refused, Text};

fn read(input: &str) -> Result<Value, ConfigError> {
    let text =
        format!("f:\n  variations: {{a: {input}}}\n  defaultRule: {{name: d, variation: a}}\n");
    let flags = semaffore_testhelpers::flags(&text)?;
    Ok(flags
        .0
        .get("f")
        .and_then(|flag| flag.variations())
        .and_then(|v| v.get("a"))
        .cloned()
        .unwrap_or(Value::Null))
}

#[rstest]
#[case::text_1_000("1_000", Int(1000))]
#[case::minus_1_000("-1_000", Int(-1000))]
#[case::text_1_000_dot_5("1_000.5", Float(1000.5))]
#[case::text_1_0e2("1_0e2", Int(1000))]
#[case::plus_plus_1_0("+1_0", Int(10))]
#[case::text_0_7("0_7", Int(7))]
#[case::text_0x1_0("0x1_0", Int(16))]
#[case::text_0b1_1("0b1_1", Int(3))]
#[case::text_1_0("1__0", Int(10))]
#[case::text_1("1_", Int(1))]
#[case::text_010("010", Int(8))]
#[case::minus_010("-010", Int(-8))]
#[case::text_007("007", Int(7))]
#[case::text_0100("0100", Int(64))]
#[case::text_08("08", Int(8))]
#[case::text_0_8("0_8", Int(8))]
#[case::text_1_0_dot_5_5("1_0.5_5", Float(10.55))]
#[case::minus_08("-08", Int(-8))]
#[case::text_09_dot_5("09.5", Float(9.5))]
#[case::text_00("00", Int(0))]
#[case::text_0_0("0_0", Int(0))]
#[case::text_0o1_7("0o1_7", Int(15))]
#[case::minus_0b1_1("-0b1_1", Int(-3))]
#[case::minus_0o1_0("-0o1_0", Int(-8))]
#[case::text_2001_01_01("2001-01-01", Refused)]
#[case::text_2001_1_1("2001-1-1", Refused)]
#[case::date_time_utc("2001-01-01T00:00:00Z", Refused)]
#[case::text_2001_01_01t00_00_00_plus_02_00("2001-01-01T00:00:00+02:00", Refused)]
#[case::text_2001_01_01_00_00_00("2001-01-01 00:00:00", Refused)]
#[case::text_2001_01_01t1_2_3_dot_5z("2001-01-01T1:2:3.5Z", Refused)]
#[case::text_2001_01_01_1_2_3("2001-01-01 1:2:3", Refused)]
#[case::text_2001_13_45("2001-13-45", Text("2001-13-45"))]
#[case::text_2001_02_30("2001-02-30", Text("2001-02-30"))]
#[case::lower_case_t_and_z("2001-01-01t00:00:00z", Text("2001-01-01t00:00:00z"))]
#[case::text_0x("0x", Text("0x"))]
#[case::text_1_2("_1", Text("_1"))]
#[case::text_1e400("1e400", Text("1e400"))]
#[case::text_12_30_45("12:30:45", Text("12:30:45"))]
#[case::text_1_30("1:30", Text("1:30"))]
#[case::text_yes("yes", Text("yes"))]
#[case::double_quoted_010("\"010\"", Text("010"))]
#[case::single_quoted_1_000("'1_000'", Text("1_000"))]
#[case::double_quoted_date("\"2001-01-01\"", Text("2001-01-01"))]
#[case::text_0x10("0x10", Int(16))]
#[case::text_0o17("0o17", Int(15))]
#[case::text_0b11("0b11", Int(3))]
#[case::minus_0x10("-0x10", Int(-16))]
#[case::plus_plus_1("+1", Int(1))]
#[case::text_9223372036854775808("9223372036854775808", Refused)]
#[case::text_18446744073709551615("18446744073709551615", Refused)]
#[case::text_123456789012345678901234567890(
    "123456789012345678901234567890",
    Float(1.234_567_890_123_456_8e29)
)]
#[case::minus_9223372036854775809("-9223372036854775809", Float(-9.223_372_036_854_776e18))]
#[case::text_1_dot_5e300("1.5e300", Float(1.5e300))]
fn variation_scalars_resolve_as_yaml_v3_does(#[case] input: &str, #[case] want: Want) {
    let got = read(input);
    match want {
        Refused => assert!(
            matches!(got, Err(ConfigError::Read(_))),
            "want the file refused, got {got:?}"
        ),
        Int(n) => assert_eq!(got.ok(), Some(Value::from(n))),
        Float(f) => assert_eq!(got.as_ref().ok(), Some(&Value::from(f)), "{got:?}"),
        Text(t) => assert_eq!(got.ok(), Some(Value::from(t))),
    }
}

#[rstest]
fn nested_and_scheduled_variations_resolve_too() {
    let text = "f:\n  variations: {a: [1_000, \"010\"], b: {k: 010}}\n  defaultRule: {name: d, variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      variations: {a: 1_0}\n";
    let flags = semaffore_testhelpers::flags(text).expect("reads");
    let flag = flags.0.get("f").expect("flag");
    let variations = flag.variations().expect("variations");
    assert_eq!(
        variations.get("a"),
        Some(&Value::Sequence(vec![
            Value::from(1000),
            Value::from("010")
        ]))
    );
    assert_eq!(
        variations.get("b").and_then(|b| b.get("k")),
        Some(&Value::from(8))
    );
    let step = flag
        .scheduled_rollout
        .as_ref()
        .and_then(|steps| steps.first())
        .expect("step");
    assert_eq!(
        step.variations.as_ref().and_then(|v| v.get("a")),
        Some(&Value::from(10))
    );
}

/// `yaml.v3` ends a plain scalar of a flow collection at a `?`, libyaml does not: each row is what Go's library says.
#[rstest]
#[case::a_question_mark_ends_a_list_entry("[a?]", true)]
#[case::a_space_before_the_question_mark("[a ?b]", true)]
#[case::in_a_hex_number("[0x80000000000?0000]", true)]
#[case::in_a_mapping_value("{k: a?}", true)]
#[case::in_a_mapping_key("{a?: b}", true)]
#[case::in_a_list_key("[a?: b]", true)]
#[case::after_a_mapping_in_a_list("[{a: 1}, b?c]", true)]
#[case::a_question_mark_first_in_a_list("[?a]", false)]
#[case::a_complex_key("{? a : b}", false)]
#[case::quoted("[\"a?\"]", false)]
#[case::in_a_block_scalar("a?b", false)]
#[case::in_a_block_list("\n      - a?b", false)]
fn a_question_mark_in_a_plain_flow_scalar_is_refused_as_yaml_v3_refuses_it(
    #[case] value: &str,
    #[case] refused: bool,
) {
    let text = format!("f:\n  variations:\n    a: {value}\n  defaultRule:\n    variation: a\n");
    let got = semaffore_testhelpers::flags(&text);
    if refused {
        assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}");
    } else {
        assert!(got.is_ok(), "{got:?}");
    }
}
