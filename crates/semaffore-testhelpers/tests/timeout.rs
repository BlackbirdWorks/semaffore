//! The guard of `TEST_TIMEOUT`.

use std::error::Error as _;
use std::time::Duration;

use rstest::rstest;
use semaffore_testhelpers::{NoAnswer, test_timeout_from, wait_until_within, within};

#[rstest]
#[case::unset(None, 300)]
#[case::seconds(Some("90s"), 90)]
#[case::minutes(Some("10m"), 600)]
fn the_guard_is_the_written_duration(#[case] input: Option<&str>, #[case] seconds: u64) {
    let got = test_timeout_from(|name| {
        assert_eq!(name, "TEST_TIMEOUT");
        input.map(str::to_owned)
    });
    assert_eq!(got, Duration::from_secs(seconds));
}

#[rstest]
fn a_bad_value_fails_with_its_name(#[values("", "slow", "90", "0s", "-1s")] value: &str) {
    let failed =
        std::panic::catch_unwind(|| test_timeout_from(|_| Some(value.to_owned()))).unwrap_err();
    let text = failed.downcast_ref::<String>().unwrap();
    assert!(text.starts_with("TEST_TIMEOUT is "), "{text}");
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

#[rstest]
#[tokio::test]
async fn work_that_never_ends_is_ended_by_the_guard() {
    let guard = Duration::from_millis(1);
    let never = std::future::pending::<()>();
    let got = within(guard, "never", never).await;
    assert!(matches!(got, Err(NoAnswer::TimedOut(_))), "{got:?}");
}

#[rstest]
#[case::never_true(false)]
#[case::a_question_that_hangs(true)]
#[tokio::test]
async fn a_wait_that_is_never_met_ends_at_the_guard(#[case] hangs: bool) {
    let guard = Duration::from_millis(1);
    let met = wait_until_within(guard, guard, async || {
        if hangs {
            std::future::pending::<()>().await;
        }
        false
    })
    .await;
    assert!(!met);
}
