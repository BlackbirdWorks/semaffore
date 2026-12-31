//! The reading of a secret: semaphore `decodeBase64` and the trim of `fromFile` (only trailing CR and LF).

use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE};
use rstest::rstest;
use semaffore_config::Secret;
use semaffore_core::{Unresolved, decode_base64, resolve_secret_with};

/// `text` with blanks and a line break in it.
fn broken_up(text: &str) -> String {
    let (start, end) = text.split_at(2);
    format!(" {start}\r\n{end}\t")
}

struct ABase64ValueIsReadAsCase {
    input: String,
    want: Option<&'static str>,
}

#[rstest]
#[case::unpadded(ABase64ValueIsReadAsCase {
            input: STANDARD.encode("abc"),
            want: Some("abc"),
        })]
#[case::padded(ABase64ValueIsReadAsCase {
            input: STANDARD.encode("ab"),
            want: Some("ab"),
        })]
#[case::no_padding_at_all(ABase64ValueIsReadAsCase {
            input: STANDARD_NO_PAD.encode("ab"),
            want: Some("ab"),
        })]
#[case::blanks_and_breaks_anywhere(ABase64ValueIsReadAsCase {
            input: broken_up(&STANDARD.encode("abc")),
            want: Some("abc"),
        })]
#[case::url_alphabet(ABase64ValueIsReadAsCase {
            input: URL_SAFE.encode("???"),
            want: Some("???"),
        })]
#[case::trailing_line_break_of_the_decoded_text(ABase64ValueIsReadAsCase {
            input: STANDARD.encode("ab\n"),
            want: Some("ab"),
        })]
#[case::leading_blank_of_the_decoded_text_is_kept(ABase64ValueIsReadAsCase {
            input: STANDARD.encode(" ab"),
            want: Some(" ab"),
        })]
#[case::wrong_padding(ABase64ValueIsReadAsCase {
            input: format!("{}=", STANDARD.encode("ab")),
            want: None,
        })]
#[case::padding_only(ABase64ValueIsReadAsCase {
            input: "=".repeat(4),
            want: None,
        })]
#[case::not_base64(ABase64ValueIsReadAsCase {
            input: "a!b".to_owned(),
            want: None,
        })]
#[case::empty(ABase64ValueIsReadAsCase {
            input: String::new(),
            want: Some(""),
        })]
fn a_base64_value_is_read_as_semaphore_reads_it(#[case] case: ABase64ValueIsReadAsCase) {
    assert_eq!(decode_base64(&case.input).as_deref(), case.want);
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

/// A reference to nothing that can be read; `dir` holds no file.
fn unreadable(from_env: Option<&str>, from_env_b64: Option<&str>, file: Option<&Path>) -> Secret {
    Secret {
        from_env: from_env.map(str::to_owned),
        from_env_b64: from_env_b64.map(str::to_owned),
        from_file: file.map(|path| path.display().to_string()),
    }
}

#[rstest]
#[case::file_missing(None, None, Some("missing"))]
#[case::file_is_a_directory(None, None, Some(""))]
#[case::variable_not_set(Some("SEMAFFORE_TEST_NEVER_SET"), None, None)]
#[case::base64_variable_not_set(None, Some("SEMAFFORE_TEST_NEVER_SET"), None)]
#[tokio::test]
async fn a_reference_that_cannot_be_read_is_an_error(
    #[case] from_env: Option<&str>,
    #[case] from_env_b64: Option<&str>,
    #[case] in_dir: Option<&str>,
) {
    let dir = tempfile::tempdir().unwrap();
    let file = in_dir.map(|name| dir.path().join(name));
    let secret = unreadable(from_env, from_env_b64, file.as_deref());
    assert_eq!(
        resolve_secret_with(Some(&secret), |_| None).await,
        Err(Unresolved)
    );
}

#[rstest]
#[tokio::test]
async fn an_absent_key_is_not_an_error() {
    assert_eq!(resolve_secret_with(None, |_| None).await, Ok(None));
}

struct AVariableIsReadThroughTheCase {
    input: (Option<&'static str>, Option<&'static str>),
    want: Result<Option<String>, Unresolved>,
}

#[rstest]
#[case::as_it_is(AVariableIsReadThroughTheCase {
            input: (Some("PLAIN"), None),
            want: Ok(Some(STANDARD.encode("abc"))),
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
        "PLAIN" => Some(STANDARD.encode("abc")),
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
