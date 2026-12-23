//! Case-insensitive string operators lower-case rune by rune, as Go's `strings.ToLower` (rows of issue 49).

use semaffore_rules::{EvalContext, Query};
use serde_json::{Map, Value, json};

#[test]
fn folds_per_character_as_go_does() {
    struct Case {
        name: &'static str,
        rule: &'static str,
        x: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "eq, dotted capital I in the context",
            rule: r#"x eq "i""#,
            x: "\u{130}",
            want: true,
        },
        Case {
            name: "eq, dotted capital I in the rule",
            rule: "x eq \"\u{130}\"",
            x: "i",
            want: true,
        },
        Case {
            name: "ne",
            rule: r#"x ne "i""#,
            x: "\u{130}",
            want: false,
        },
        Case {
            name: "co",
            rule: r#"x co "i""#,
            x: "a\u{130}b",
            want: true,
        },
        Case {
            name: "sw",
            rule: r#"x sw "i""#,
            x: "\u{130}x",
            want: true,
        },
        Case {
            name: "ew",
            rule: r#"x ew "i""#,
            x: "x\u{130}",
            want: true,
        },
        Case {
            name: "in is case sensitive",
            rule: r#"x in ["i"]"#,
            x: "\u{130}",
            want: false,
        },
        Case {
            name: "capital sigma is always sigma",
            rule: "x eq \"\u{3b1}\u{3c2}\"",
            x: "\u{391}\u{3a3}",
            want: false,
        },
        Case {
            name: "capital sigma folds to sigma",
            rule: "x eq \"\u{3b1}\u{3c3}\"",
            x: "\u{391}\u{3a3}",
            want: true,
        },
        Case {
            name: "kelvin sign",
            rule: r#"x eq "k""#,
            x: "\u{212a}",
            want: true,
        },
        Case {
            name: "ascii capitals in the context",
            rule: r#"x ew "@corp.example""#,
            x: "Seven@CORP.Example",
            want: true,
        },
        Case {
            name: "ascii capitals in the rule",
            rule: r#"x eq "PRO""#,
            x: "pro",
            want: true,
        },
        Case {
            name: "ascii in lower case",
            rule: r#"x sw "pro""#,
            x: "professional",
            want: true,
        },
    ];
    for case in cases {
        let attrs: Map<String, Value> = json!({"x": case.x})
            .as_object()
            .cloned()
            .unwrap_or_default();
        let ctx = EvalContext::new(&attrs, "", false);
        let got = Query::parse(case.rule).unwrap().matches(&ctx);
        assert_eq!(got, Ok(case.want), "{}", case.name);
    }
}
