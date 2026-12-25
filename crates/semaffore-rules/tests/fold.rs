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

#[test]
fn several_terms_that_read_one_attribute_fold_it_alike() {
    struct Case {
        name: &'static str,
        rule: &'static str,
        x: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "upper case, all terms hold",
            rule: r#"x sw "ab" and x co "bc" and x ew "cd" and x eq "abcd""#,
            x: "ABcD",
            want: true,
        },
        Case {
            name: "upper case, only the last term holds",
            rule: r#"x eq "zz" or x co "zz" or x ew "cd""#,
            x: "ABcD",
            want: true,
        },
        Case {
            name: "two attributes keep their own forms",
            rule: "x eq \"i\" and y eq \"b\" and x co \"i\"",
            x: "\u{130}",
            want: true,
        },
    ];
    for case in cases {
        let mut attributes = Map::new();
        attributes.insert("x".to_owned(), json!(case.x));
        attributes.insert("y".to_owned(), Value::from("B"));
        let ctx = EvalContext::new(&attributes, "user", false);
        let query = Query::parse(case.rule).unwrap_or_else(|e| panic!("{}: {e}", case.name));
        assert_eq!(query.matches(&ctx), Ok(case.want), "{}", case.name);
    }
}
