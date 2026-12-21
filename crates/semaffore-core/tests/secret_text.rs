//! The reading of a secret: semaphore `decodeBase64` and the trim of `fromFile` (only trailing CR and LF).

use semaffore_config::Secret;
use semaffore_core::secret::{decode_base64, optional_secret};

#[test]
fn a_base64_value_is_read_as_semaphore_reads_it() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "unpadded",
            input: "YWJj",
            want: Some("abc"),
        },
        Case {
            name: "padded",
            input: "YWI=",
            want: Some("ab"),
        },
        Case {
            name: "no padding at all",
            input: "YWI",
            want: Some("ab"),
        },
        Case {
            name: "blanks and breaks anywhere",
            input: " YW\r\nJj\t",
            want: Some("abc"),
        },
        Case {
            name: "url alphabet",
            input: "Pz8_",
            want: Some("???"),
        },
        Case {
            name: "trailing line break of the decoded text",
            input: "YWIK",
            want: Some("ab"),
        },
        Case {
            name: "leading blank of the decoded text is kept",
            input: "IGFi",
            want: Some(" ab"),
        },
        Case {
            name: "wrong padding",
            input: "YWI==",
            want: None,
        },
        Case {
            name: "padding only",
            input: "====",
            want: None,
        },
        Case {
            name: "not base64",
            input: "a!b",
            want: None,
        },
        Case {
            name: "empty",
            input: "",
            want: Some(""),
        },
    ];
    for case in cases {
        assert_eq!(
            decode_base64(case.input).as_deref(),
            case.want,
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_file_loses_only_its_trailing_line_break() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        ("plain", "abc", "abc"),
        ("lf", "abc\n", "abc"),
        ("crlf", "abc\r\n", "abc"),
        ("blanks are kept", "  abc  \n", "  abc  "),
        ("inner break is kept", "a\nb\n", "a\nb"),
    ];
    for (name, content, want) in cases {
        let path = dir.path().join("secret");
        std::fs::write(&path, content).unwrap();
        let secret = Secret {
            from_env: None,
            from_env_b64: None,
            from_file: Some(path.display().to_string()),
        };
        assert_eq!(
            optional_secret(Some(&secret)).await.as_deref(),
            Some(want),
            "{name}"
        );
    }
}
