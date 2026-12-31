//! `Refusal::body`: the fixed texts of the 401.

use rstest::rstest;
use semaffore_http::Refusal;

#[rstest]
#[case::missing(
    Refusal::Missing,
    "{\"message\":\"missing value in request header\"}\n"
)]
#[case::invalid(
    Refusal::Invalid,
    "{\"message\":\"invalid value in request header\"}\n"
)]
#[case::wrong_key(Refusal::Key, "{\"message\":\"Unauthorized\"}\n")]
#[case::wrong_bearer(
    Refusal::Bearer,
    "{\"message\":\"authenticating the API key: code=401, message=invalid key\"}\n"
)]
fn refusal_body(#[case] refusal: Refusal, #[case] want: &str) {
    assert_eq!(refusal.body(), want);
}
