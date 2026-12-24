//! Plain scalars of a variation read as `gopkg.in/yaml.v3` reads them (rows run through semaphore's reader).

use semaffore_config::ConfigError;
use yaml_serde::Value;

enum Want {
    Int(i64),
    Float(f64),
    Text(&'static str),
    Refused,
}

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

#[test]
fn variation_scalars_resolve_as_yaml_v3_does() {
    use Want::{Float, Int, Refused, Text};
    let cases = [
        ("1_000", Int(1000)),
        ("-1_000", Int(-1000)),
        ("1_000.5", Float(1000.5)),
        ("1_0e2", Int(1000)),
        ("+1_0", Int(10)),
        ("0_7", Int(7)),
        ("0x1_0", Int(16)),
        ("0b1_1", Int(3)),
        ("1__0", Int(10)),
        ("1_", Int(1)),
        ("010", Int(8)),
        ("-010", Int(-8)),
        ("007", Int(7)),
        ("0100", Int(64)),
        ("08", Int(8)),
        ("0_8", Int(8)),
        ("1_0.5_5", Float(10.55)),
        ("-08", Int(-8)),
        ("09.5", Float(9.5)),
        ("00", Int(0)),
        ("0_0", Int(0)),
        ("0o1_7", Int(15)),
        ("-0b1_1", Int(-3)),
        ("-0o1_0", Int(-8)),
        ("2001-01-01", Refused),
        ("2001-1-1", Refused),
        ("2001-01-01T00:00:00Z", Refused),
        ("2001-01-01T00:00:00+02:00", Refused),
        ("2001-01-01 00:00:00", Refused),
        ("2001-01-01T1:2:3.5Z", Refused),
        ("2001-01-01 1:2:3", Refused),
        ("2001-13-45", Text("2001-13-45")),
        ("2001-02-30", Text("2001-02-30")),
        ("2001-01-01t00:00:00z", Text("2001-01-01t00:00:00z")),
        ("0x", Text("0x")),
        ("_1", Text("_1")),
        ("1e400", Text("1e400")),
        ("12:30:45", Text("12:30:45")),
        ("1:30", Text("1:30")),
        ("yes", Text("yes")),
        ("\"010\"", Text("010")),
        ("'1_000'", Text("1_000")),
        ("\"2001-01-01\"", Text("2001-01-01")),
        ("0x10", Int(16)),
        ("0o17", Int(15)),
        ("0b11", Int(3)),
        ("-0x10", Int(-16)),
        ("+1", Int(1)),
        ("9223372036854775808", Refused),
        ("18446744073709551615", Refused),
        (
            "123456789012345678901234567890",
            Float(1.234_567_890_123_456_8e29),
        ),
        ("-9223372036854775809", Float(-9.223_372_036_854_776e18)),
        ("1.5e300", Float(1.5e300)),
    ];
    for (input, want) in cases {
        let got = read(input);
        match want {
            Refused => assert!(
                matches!(got, Err(ConfigError::Read(_))),
                "{input}: want the file refused, got {got:?}"
            ),
            Int(n) => assert_eq!(got.ok(), Some(Value::from(n)), "{input}"),
            Float(f) => assert_eq!(got.as_ref().ok(), Some(&Value::from(f)), "{input}: {got:?}"),
            Text(t) => assert_eq!(got.ok(), Some(Value::from(t)), "{input}"),
        }
    }
}

#[test]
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
#[test]
fn a_question_mark_in_a_plain_flow_scalar_is_refused_as_yaml_v3_refuses_it() {
    struct Case {
        value: &'static str,
        refused: bool,
    }
    let case = |value, refused| Case { value, refused };
    let cases = [
        case("[a?]", true),
        case("[a ?b]", true),
        case("[0x80000000000?0000]", true),
        case("{k: a?}", true),
        case("{a?: b}", true),
        case("[a?: b]", true),
        case("[{a: 1}, b?c]", true),
        case("[?a]", false),
        case("{? a : b}", false),
        case("[\"a?\"]", false),
        case("a?b", false),
        case("\n      - a?b", false),
    ];
    for case in cases {
        let text = format!(
            "f:\n  variations:\n    a: {}\n  defaultRule:\n    variation: a\n",
            case.value
        );
        let got = semaffore_testhelpers::flags(&text);
        if case.refused {
            assert!(
                matches!(got, Err(ConfigError::Yaml(_))),
                "{}: {got:?}",
                case.value
            );
        } else {
            assert!(got.is_ok(), "{}: {got:?}", case.value);
        }
    }
}
