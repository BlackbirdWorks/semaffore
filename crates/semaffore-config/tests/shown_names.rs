//! A name of the file that holds a character that does not print is told with it escaped.

use semaffore_config::{Bootstrap, Overrides, printable, shown_name};

// used by the library of this package
use jiff as _;
use proptest as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;
use yaml_serde as _;

#[test]
fn a_shown_name_escapes_what_does_not_print() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "a right to left override",
            input: "a\u{202e}b",
            want: "a\\u{202e}b",
        },
        Case {
            name: "a line separator",
            input: "a\u{2028}b",
            want: "a\\u{2028}b",
        },
        Case {
            name: "a control character is left out",
            input: "a\tb",
            want: "ab",
        },
        Case {
            name: "quotes and backslashes stay",
            input: "a\"b'c\\d é",
            want: "a\"b'c\\d é",
        },
        Case {
            name: "a Thai name stays readable",
            input: "ชื่อ",
            want: "ชื่อ",
        },
        Case {
            name: "a Hindi name stays readable",
            input: "हिन्दी",
            want: "हिन्दी",
        },
        Case {
            name: "a decomposed accent stays",
            input: "cafe\u{301}",
            want: "cafe\u{301}",
        },
        Case {
            name: "a no-break space stays",
            input: "a\u{a0}b",
            want: "a\u{a0}b",
        },
        Case {
            name: "a soft hyphen is a format character",
            input: "a\u{ad}b",
            want: "a\\u{ad}b",
        },
        Case {
            name: "an escape sequence loses its escape character",
            input: "a\u{1b}[31mb",
            want: "a[31mb",
        },
    ];
    for case in cases {
        assert_eq!(shown_name(case.input), case.want, "{}", case.name);
    }
}

#[test]
fn a_printed_line_escapes_control_and_format_characters_only() {
    let cases = [
        ("an escape sequence", "a\u{1b}[31mb", "a\\u{1b}[31mb"),
        ("a line break", "a\nb", "a\\nb"),
        ("a bidirectional isolate", "a\u{2066}b", "a\\u{2066}b"),
        ("a paragraph separator", "a\u{2029}b", "a\\u{2029}b"),
        ("a combining mark at the start", "\u{301}a", "\u{301}a"),
        ("Thai and no-break space", "ชื่อ\u{a0}x", "ชื่อ\u{a0}x"),
    ];
    for (name, input, want) in cases {
        assert_eq!(printable(input), want, "{name}");
    }
}

#[test]
fn a_refusal_of_the_start_escapes_the_name_of_a_connection() {
    let text = "version: 2\nconnections:\n  \"a\u{202e}b\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: none, prefix: src/}\n";
    let error = Bootstrap::from_yaml_with(text, &Overrides::default())
        .err()
        .map_or_else(String::new, |error| error.to_string());
    assert_eq!(
        (error.contains('\u{202e}'), error.contains("a\\u{202e}b")),
        (false, true),
        "{error}"
    );
}
