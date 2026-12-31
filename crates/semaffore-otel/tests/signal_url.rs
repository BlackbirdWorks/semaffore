//! The URL an exporter posts to for a base endpoint: the signal path goes on the path; a query and a fragment are not
//! sent, as the Go exporter builds it (it can carry a credential).
#![cfg(test)]

use rstest::rstest;
use semaffore_otel::signal_url;

#[rstest]
#[case::host_only("http://collector:4318", "http://collector:4318/v1/traces")]
#[case::a_path_with_a_trailing_slash(
    "http://collector/base/p/",
    "http://collector/base/p/v1/traces"
)]
#[case::a_query_is_not_sent(
    "http://collector/base/p?probe=zz",
    "http://collector/base/p/v1/traces"
)]
#[case::a_query_and_a_fragment_are_not_sent(
    "http://collector/base?a=b#frag",
    "http://collector/base/v1/traces"
)]
fn the_signal_path_goes_on_the_path_and_the_query_is_dropped(
    #[case] base: &str,
    #[case] want: &str,
) {
    assert_eq!(signal_url(base, "v1/traces"), want);
}
