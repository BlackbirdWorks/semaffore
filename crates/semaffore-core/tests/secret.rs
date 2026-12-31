//! The reading of a secret: semaphore `decodeBase64` and the trim of `fromFile` (only trailing CR and LF).

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE};
use rstest::rstest;
use semaffore_config::Secret;
use semaffore_core::Unresolved;

/// `text` with blanks and a line break in it.
fn broken_up(text: &str) -> String {
    let (start, end) = text.split_at(2);
    format!(" {start}\r\n{end}\t")
}

struct Base64Case {
    input: String,
    want: Option<&'static str>,
}

#[rstest]
#[case::unpadded(Base64Case {
            input: STANDARD.encode("abc"),
            want: Some("abc"),
        })]
#[case::padded(Base64Case {
            input: STANDARD.encode("ab"),
            want: Some("ab"),
        })]
#[case::no_padding_at_all(Base64Case {
            input: STANDARD_NO_PAD.encode("ab"),
            want: Some("ab"),
        })]
#[case::blanks_and_breaks_anywhere(Base64Case {
            input: broken_up(&STANDARD.encode("abc")),
            want: Some("abc"),
        })]
#[case::url_alphabet(Base64Case {
            input: URL_SAFE.encode("???"),
            want: Some("???"),
        })]
#[case::trailing_line_break_of_the_decoded_text(Base64Case {
            input: STANDARD.encode("ab\n"),
            want: Some("ab"),
        })]
#[case::leading_blank_of_the_decoded_text_is_kept(Base64Case {
            input: STANDARD.encode(" ab"),
            want: Some(" ab"),
        })]
#[case::wrong_padding(Base64Case {
            input: format!("{}=", STANDARD.encode("ab")),
            want: None,
        })]
#[case::padding_only(Base64Case {
            input: "=".repeat(4),
            want: None,
        })]
#[case::not_base64(Base64Case {
            input: "a!b".to_owned(),
            want: None,
        })]
#[case::empty(Base64Case {
            input: String::new(),
            want: Some(""),
        })]
fn decode_base64(#[case] case: Base64Case) {
    assert_eq!(
        semaffore_core::decode_base64(&case.input).as_deref(),
        case.want
    );
}

/// Where a secret points, for one row: a variable, a base64 variable, and a file of a directory that holds only
/// `secret`, with this content.
#[derive(Default)]
struct Points {
    from_env: Option<&'static str>,
    from_env_b64: Option<&'static str>,
    file: Option<&'static str>,
    content: &'static str,
}

fn file(content: &'static str) -> Points {
    Points {
        file: Some("secret"),
        content,
        ..Points::default()
    }
}

fn variables(from_env: Option<&'static str>, from_env_b64: Option<&'static str>) -> Points {
    Points {
        from_env,
        from_env_b64,
        ..Points::default()
    }
}

fn path(name: &'static str) -> Points {
    Points {
        file: Some(name),
        ..Points::default()
    }
}

#[rstest]
#[case::an_absent_key_is_not_an_error(None, Ok(None))]
#[case::a_file_as_it_is(Some(file("abc")), Ok(Some("abc".into())))]
#[case::a_file_loses_its_trailing_lf(Some(file("abc\n")), Ok(Some("abc".into())))]
#[case::a_file_loses_its_trailing_crlf(Some(file("abc\r\n")), Ok(Some("abc".into())))]
#[case::a_file_keeps_its_blanks(Some(file("  abc  \n")), Ok(Some("  abc  ".into())))]
#[case::a_file_keeps_an_inner_break(Some(file("a\nb\n")), Ok(Some("a\nb".into())))]
#[case::file_missing(Some(path("missing")), Err(Unresolved))]
#[case::file_is_a_directory(Some(path("")), Err(Unresolved))]
// "YWJj" is `abc` in base64: it comes back as it is
#[case::a_variable_as_it_is(Some(variables(Some("PLAIN"), None)), Ok(Some("YWJj".into())))]
#[case::a_base64_variable(Some(variables(None, Some("PLAIN"))), Ok(Some("abc".into())))]
#[case::a_variable_that_is_not_base64(Some(variables(None, Some("BROKEN"))), Err(Unresolved))]
#[case::variable_not_set(Some(variables(Some("OTHER"), None)), Err(Unresolved))]
#[case::base64_variable_not_set(Some(variables(None, Some("OTHER"))), Err(Unresolved))]
#[tokio::test]
async fn resolve_secret_with(
    #[case] points: Option<Points>,
    #[case] want: Result<Option<String>, Unresolved>,
) {
    let dir = tempfile::tempdir().unwrap();
    let secret = points.map(|points| {
        std::fs::write(dir.path().join("secret"), points.content).unwrap();
        Secret {
            from_env: points.from_env.map(str::to_owned),
            from_env_b64: points.from_env_b64.map(str::to_owned),
            from_file: points
                .file
                .map(|name| dir.path().join(name).display().to_string()),
        }
    });
    let var = |name: &str| match name {
        "PLAIN" => Some(STANDARD.encode("abc")),
        "BROKEN" => Some("!".to_owned()),
        _ => None,
    };
    assert_eq!(
        semaffore_core::resolve_secret_with(secret.as_ref(), var).await,
        want
    );
}
