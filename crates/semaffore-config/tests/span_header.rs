//! Headers that never go on a span.

use rstest::rstest;
use semaffore_config::{SpanHeaderError, check_span_header};

/// The tag of a bulk answer can be derived from the API key, so the header that sends it back is refused too.
#[rstest]
#[case::the_api_key("x-api-key", Err(SpanHeaderError::Credential))]
#[case::the_tag_that_a_client_holds("if-none-match", Err(SpanHeaderError::Credential))]
#[case::in_any_case("If-None-Match", Err(SpanHeaderError::Credential))]
#[case::another_header("x-request-id", Ok(()))]
fn span_header(#[case] name: &str, #[case] want: Result<(), SpanHeaderError>) {
    assert_eq!(check_span_header(name, &[]), want);
}
