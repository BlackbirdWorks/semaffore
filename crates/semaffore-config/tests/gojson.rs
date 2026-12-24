//! The bytes of the answers are the bytes of Go's `encoding/json` (rows of issue 51; the `ETag` hashes them).

use semaffore_config::gojson::to_vec;
use serde_json::Value;

#[test]
fn encodes_as_go_does() {
    struct Case {
        name: &'static str,
        json: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "integral float",
            json: "100.0",
            want: "100",
        },
        Case {
            name: "list with an integral float",
            json: r#"[3, 1.0, "z"]"#,
            want: r#"[3,1,"z"]"#,
        },
        Case {
            name: "object member",
            json: "{\"k\": 1.0, \"a\": \"\u{e9}<\"}",
            want: "{\"a\":\"\u{e9}\\u003c\",\"k\":1}",
        },
        Case {
            name: "html and line separators",
            json: "\"al\\\"pha\\n\u{e9}<>&\\u2028x\\u2029\"",
            want: "\"al\\\"pha\\n\u{e9}\\u003c\\u003e\\u0026\\u2028x\\u2029\"",
        },
        Case {
            name: "fraction",
            json: "1.5",
            want: "1.5",
        },
        Case {
            name: "negative zero",
            json: "-0.0",
            want: "-0",
        },
        Case {
            name: "zero",
            json: "0.0",
            want: "0",
        },
        Case {
            name: "integer stays",
            json: "9007199254740993",
            want: "9007199254740993",
        },
        Case {
            name: "float past 2^53",
            json: "9007199254740993.0",
            want: "9007199254740992",
        },
        Case {
            name: "1e20 has no exponent",
            json: "1e20",
            want: "100000000000000000000",
        },
        Case {
            name: "1e21 has the exponent",
            json: "1e21",
            want: "1e+21",
        },
        Case {
            name: "1.5e300",
            json: "1.5e300",
            want: "1.5e+300",
        },
        Case {
            name: "1e-6 has no exponent",
            json: "1e-6",
            want: "0.000001",
        },
        Case {
            name: "1e-7 has the exponent",
            json: "1e-7",
            want: "1e-7",
        },
        Case {
            name: "negative small",
            json: "-2.5e-10",
            want: "-2.5e-10",
        },
        Case {
            name: "shortest digits",
            json: "0.1",
            want: "0.1",
        },
        Case {
            name: "control characters",
            json: r#""\u0001\t\b\f""#,
            want: r#""\u0001\t\b\f""#,
        },
    ];
    for case in cases {
        let value: Value = serde_json::from_str(case.json).unwrap();
        let got = String::from_utf8(to_vec(&value).unwrap()).unwrap();
        assert_eq!(got, case.want, "{}", case.name);
    }
}

/// The bytes that lead the line separators lead other signs too: those stay, and so does text with nothing to escape.
#[test]
fn text_with_nothing_to_escape_is_written_as_it_is() {
    for text in ["plain \u{e9}", "\u{20ac} 5 \u{2030}"] {
        let got = String::from_utf8(to_vec(&Value::from(text)).unwrap()).unwrap();
        assert_eq!(got, format!("\"{text}\""), "{text}");
    }
}
