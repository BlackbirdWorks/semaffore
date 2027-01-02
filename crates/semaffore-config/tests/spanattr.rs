//! Which names may go on a span (semaphore `pkgs/spanattr`).

#![cfg(test)]

use rstest::rstest;
use semaffore_config::SpanHeaderError;

// used by the library of this package
use jiff as _;
use proptest as _;
use semaffore_testhelpers as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;

#[rstest]
#[case::a_name("X-Tenant", Ok(()))]
#[case::every_sign_of_a_token("a!#$%&'+-.^_`|~9", Ok(()))]
#[case::a_credential_is_a_name_too("Authorization", Ok(()))]
#[case::empty("", Err(SpanHeaderError::Empty))]
#[case::a_wildcard("x-*", Err(SpanHeaderError::Wildcard))]
#[case::a_space("x tenant", Err(SpanHeaderError::NotToken))]
#[case::a_colon("x:y", Err(SpanHeaderError::NotToken))]
#[case::a_quote("x-\"y", Err(SpanHeaderError::NotToken))]
#[case::not_ascii("é", Err(SpanHeaderError::NotToken))]
fn check_header_name(#[case] name: &str, #[case] want: Result<(), SpanHeaderError>) {
    assert_eq!(semaffore_config::check_header_name(name), want);
}

#[rstest]
#[case::a_name("X-Tenant", &[], Ok(()))]
#[case::a_credential("cookie", &[], Err(SpanHeaderError::Credential))]
#[case::a_credential_in_any_case("X-API-Key", &[], Err(SpanHeaderError::Credential))]
#[case::refused_by_the_operator("X-Tenant", &["x-tenant"], Err(SpanHeaderError::Operator))]
#[case::another_name_is_refused("X-Tenant", &["x-team"], Ok(()))]
#[case::a_credential_comes_first("Cookie", &["cookie"], Err(SpanHeaderError::Credential))]
#[case::the_name_is_checked_first("x-*", &["x-*"], Err(SpanHeaderError::Wildcard))]
#[case::the_rule_of_the_bootstrap_list_is_not_this_one("If-None-Match", &[], Ok(()))]
fn check_span_header(
    #[case] name: &str,
    #[case] refused: &[&str],
    #[case] want: Result<(), SpanHeaderError>,
) {
    let refused: Vec<String> = refused.iter().map(|&name| name.to_owned()).collect();
    assert_eq!(semaffore_config::check_span_header(name, &refused), want);
}
