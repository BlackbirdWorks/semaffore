//! `decode_events`: what a collector body holds.

use rstest::rstest;
use semaffore_http::{Admission, CollectError};

/// How many events `body` holds, with room for two, every flag public and exporters that take all.
fn received(body: &str) -> Result<u64, CollectError> {
    let admission = Admission {
        limit: 2,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    semaffore_http::decode_events(body.as_bytes(), &admission).map(|batch| batch.received)
}

#[rstest]
#[case::no_events(r#"{"meta":{},"events":[]}"#, 0)]
#[case::one_event(r#"{"events":[{"kind":"feature","key":"f"}]}"#, 1)]
#[case::at_the_limit(r#"{"events":[{},{}]}"#, 2)]
fn decode_events(#[case] body: &str, #[case] want: u64) {
    assert_eq!(received(body), Ok(want));
}

#[rstest]
#[case::over_the_limit(r#"{"events":[{},{},{}]}"#, CollectError::TooMany(2))]
#[case::not_json("events", CollectError::Invalid)]
#[case::an_empty_body("", CollectError::Invalid)]
#[case::a_list_for_the_body("[]", CollectError::Invalid)]
#[case::events_that_are_no_list(r#"{"events":3}"#, CollectError::Invalid)]
fn decode_events_errors(#[case] body: &str, #[case] want: CollectError) {
    assert_eq!(received(body), Err(want));
}
