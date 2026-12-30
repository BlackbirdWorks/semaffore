//! The guard of `TEST_TIMEOUT`.

use std::error::Error as _;
use std::time::Duration;

use rstest::rstest;
use semaffore_testhelpers::{NoAnswer, test_timeout_from};

#[test]
fn the_guard_is_the_written_duration() {
    struct Case {
        name: &'static str,
        input: Option<&'static str>,
        want: Duration,
    }
    let cases = [
        Case {
            name: "unset",
            input: None,
            want: Duration::from_secs(300),
        },
        Case {
            name: "seconds",
            input: Some("90s"),
            want: Duration::from_secs(90),
        },
        Case {
            name: "minutes",
            input: Some("10m"),
            want: Duration::from_secs(600),
        },
    ];
    for case in cases {
        let got = test_timeout_from(|name| {
            assert_eq!(name, "TEST_TIMEOUT", "{}", case.name);
            case.input.map(str::to_owned)
        });
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn a_bad_value_fails_with_its_name() {
    for value in ["", "slow", "90", "0s", "-1s"] {
        let failed =
            std::panic::catch_unwind(|| test_timeout_from(|_| Some(value.to_owned()))).unwrap_err();
        let text = failed.downcast_ref::<String>().unwrap();
        assert!(text.starts_with("TEST_TIMEOUT is "), "{value:?}: {text}");
    }
}

#[rstest]
#[case::timed_out(NoAnswer::TimedOut("a number".to_owned()), "a number", None)]
#[case::no_thread(
    NoAnswer::NoThread(std::io::Error::other("refused")),
    "no thread for the work",
    Some("refused")
)]
fn no_answer_keeps_its_cause(
    #[case] error: NoAnswer,
    #[case] text: &str,
    #[case] cause: Option<&str>,
) {
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .map(ToString::to_string);
    assert_eq!(error.to_string(), text);
    assert_eq!(source.as_deref(), cause);
}
