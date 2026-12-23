//! The reading of a secret: semaphore `decodeBase64` and the trim of `fromFile` (only trailing CR and LF).

use semaffore_config::Secret;
use semaffore_core::secret::{Unresolved, decode_base64, resolve_secret_with};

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
            resolve_secret_with(Some(&secret), |_| None).await,
            Ok(Some(want.to_owned())),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_reference_that_cannot_be_read_is_an_error_and_an_absent_key_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing").display().to_string();
    let directory = dir.path().display().to_string();
    let rows = [
        (
            "file missing",
            Secret {
                from_env: None,
                from_env_b64: None,
                from_file: Some(missing),
            },
        ),
        (
            "file is a directory",
            Secret {
                from_env: None,
                from_env_b64: None,
                from_file: Some(directory),
            },
        ),
        (
            "variable not set",
            Secret {
                from_env: Some("SEMAFFORE_TEST_NEVER_SET".to_owned()),
                from_env_b64: None,
                from_file: None,
            },
        ),
        (
            "base64 variable not set",
            Secret {
                from_env: None,
                from_env_b64: Some("SEMAFFORE_TEST_NEVER_SET".to_owned()),
                from_file: None,
            },
        ),
    ];
    for (name, secret) in rows {
        assert_eq!(
            resolve_secret_with(Some(&secret), |_| None).await,
            Err(Unresolved),
            "{name}"
        );
    }
    assert_eq!(
        resolve_secret_with(None, |_| None).await,
        Ok(None),
        "key absent"
    );
}

#[tokio::test]
async fn a_variable_is_read_through_the_lookup() {
    struct Case {
        name: &'static str,
        input: (Option<&'static str>, Option<&'static str>),
        want: Result<Option<String>, Unresolved>,
    }
    let cases = [
        Case {
            name: "as it is",
            input: (Some("PLAIN"), None),
            want: Ok(Some("YWJj".to_owned())),
        },
        Case {
            name: "base64",
            input: (None, Some("PLAIN")),
            want: Ok(Some("abc".to_owned())),
        },
        Case {
            name: "not base64",
            input: (None, Some("BROKEN")),
            want: Err(Unresolved),
        },
        Case {
            name: "not set",
            input: (Some("OTHER"), None),
            want: Err(Unresolved),
        },
    ];
    let var = |name: &str| match name {
        "PLAIN" => Some("YWJj".to_owned()),
        "BROKEN" => Some("!".to_owned()),
        _ => None,
    };
    for case in cases {
        let (from_env, from_env_b64) = case.input;
        let secret = Secret {
            from_env: from_env.map(str::to_owned),
            from_env_b64: from_env_b64.map(str::to_owned),
            from_file: None,
        };
        assert_eq!(
            resolve_secret_with(Some(&secret), var).await,
            case.want,
            "{}",
            case.name
        );
    }
}
