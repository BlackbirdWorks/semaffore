//! A name of the file that holds a character that does not print is told with it escaped.

use semaffore_config::{Bootstrap, Overrides, shown_name};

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
    ];
    for case in cases {
        assert_eq!(shown_name(case.input), case.want, "{}", case.name);
    }
}

#[test]
fn a_refusal_of_the_start_escapes_the_name_of_a_connection() {
    let text = "version: 2\nconnections:\n  \"a\u{202e}b\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: none, prefix: src/}\n";
    let error = Bootstrap::from_yaml_with(text, &Overrides::default())
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert_eq!(
        (error.contains('\u{202e}'), error.contains("a\\u{202e}b")),
        (false, true),
        "{error}"
    );
}
