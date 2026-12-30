//! The reading of a secret: semaphore `decodeBase64` and the trim of `fromFile` (only trailing CR and LF).

use rstest::rstest;
use semaffore_config::Secret;
use semaffore_core::{Unresolved, decode_base64, resolve_secret_with};

struct ABase64ValueIsReadAsCase {
    input: &'static str,
    want: Option<&'static str>,
}

#[rstest]
#[case::unpadded(ABase64ValueIsReadAsCase {
            input: "YWJj",
            want: Some("abc"),
        })]
#[case::padded(ABase64ValueIsReadAsCase {
            input: "YWI=",
            want: Some("ab"),
        })]
#[case::no_padding_at_all(ABase64ValueIsReadAsCase {
            input: "YWI",
            want: Some("ab"),
        })]
#[case::blanks_and_breaks_anywhere(ABase64ValueIsReadAsCase {
            input: " YW\r\nJj\t",
            want: Some("abc"),
        })]
#[case::url_alphabet(ABase64ValueIsReadAsCase {
            input: "Pz8_",
            want: Some("???"),
        })]
#[case::trailing_line_break_of_the_decoded_text(ABase64ValueIsReadAsCase {
            input: "YWIK",
            want: Some("ab"),
        })]
#[case::leading_blank_of_the_decoded_text_is_kept(ABase64ValueIsReadAsCase {
            input: "IGFi",
            want: Some(" ab"),
        })]
#[case::wrong_padding(ABase64ValueIsReadAsCase {
            input: "YWI==",
            want: None,
        })]
#[case::padding_only(ABase64ValueIsReadAsCase {
            input: "====",
            want: None,
        })]
#[case::not_base64(ABase64ValueIsReadAsCase {
            input: "a!b",
            want: None,
        })]
#[case::empty(ABase64ValueIsReadAsCase {
            input: "",
            want: Some(""),
        })]
#[test]
fn a_base64_value_is_read_as_semaphore_reads_it(#[case] case: ABase64ValueIsReadAsCase) {
    assert_eq!(decode_base64(case.input).as_deref(), case.want);
}

#[rstest]
#[case::plain("abc", "abc")]
#[case::lf("abc\n", "abc")]
#[case::crlf("abc\r\n", "abc")]
#[case::blanks_are_kept("  abc  \n", "  abc  ")]
#[case::inner_break_is_kept("a\nb\n", "a\nb")]
#[tokio::test]
async fn a_file_loses_only_its_trailing_line_break(#[case] content: &str, #[case] want: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("secret");
    std::fs::write(&path, content).unwrap();
    let secret = Secret {
        from_env: None,
        from_env_b64: None,
        from_file: Some(path.display().to_string()),
    };
    assert_eq!(
        resolve_secret_with(Some(&secret), |_| None).await,
        Ok(Some(want.to_owned()))
    );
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

struct AVariableIsReadThroughTheCase {
    input: (Option<&'static str>, Option<&'static str>),
    want: Result<Option<String>, Unresolved>,
}

#[rstest]
#[case::as_it_is(AVariableIsReadThroughTheCase {
            input: (Some("PLAIN"), None),
            want: Ok(Some("YWJj".to_owned())),
        })]
#[case::base64(AVariableIsReadThroughTheCase {
            input: (None, Some("PLAIN")),
            want: Ok(Some("abc".to_owned())),
        })]
#[case::not_base64(AVariableIsReadThroughTheCase {
            input: (None, Some("BROKEN")),
            want: Err(Unresolved),
        })]
#[case::not_set(AVariableIsReadThroughTheCase {
            input: (Some("OTHER"), None),
            want: Err(Unresolved),
        })]
#[tokio::test]
async fn a_variable_is_read_through_the_lookup(#[case] case: AVariableIsReadThroughTheCase) {
    let var = |name: &str| match name {
        "PLAIN" => Some("YWJj".to_owned()),
        "BROKEN" => Some("!".to_owned()),
        _ => None,
    };
    let (from_env, from_env_b64) = case.input;
    let secret = Secret {
        from_env: from_env.map(str::to_owned),
        from_env_b64: from_env_b64.map(str::to_owned),
        from_file: None,
    };
    assert_eq!(resolve_secret_with(Some(&secret), var).await, case.want);
}
