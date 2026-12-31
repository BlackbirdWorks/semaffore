//! The classes of a failed start-up check.

use rstest::rstest;
use semaffore_core::{Class, TlsFault};

#[rstest]
#[case::refused(Class::Refused, "nothing listens at the address")]
#[case::timeout(Class::Timeout, "no answer within the bound")]
#[case::dns(Class::Dns, "the name does not resolve")]
#[case::unknown_issuer(Class::Tls(TlsFault::UnknownIssuer), "unknown issuer")]
#[case::name_mismatch(Class::Tls(TlsFault::NameMismatch), "name mismatch")]
#[case::expired(Class::Tls(TlsFault::Expired), "expired or not valid yet")]
#[case::ca_as_server(Class::Tls(TlsFault::CaAsServer), "marked as a CA")]
#[case::other_tls(Class::Tls(TlsFault::Other), "check tls.enable")]
#[case::auth(Class::Auth, "the credentials were refused")]
#[case::permission(Class::Permission, "may not run the check")]
#[case::not_found(Class::NotFound, "does not exist")]
#[case::waiting(Class::Waiting(jiff::Timestamp::UNIX_EPOCH), "asked for a wait")]
#[case::other(Class::Other, "the check failed")]
#[case::not_used(Class::NotUsed, "nothing uses the connection")]
fn cause(#[case] class: Class, #[case] holds: &str) {
    assert!(class.cause().contains(holds), "{}", class.cause());
}

#[rstest]
#[case::refused(Class::Refused, "refused")]
#[case::timeout(Class::Timeout, "timeout")]
#[case::dns(Class::Dns, "dns")]
#[case::tls(Class::Tls(TlsFault::Other), "tls")]
#[case::auth(Class::Auth, "auth")]
#[case::permission(Class::Permission, "permission")]
#[case::not_found(Class::NotFound, "not_found")]
#[case::waiting(Class::Waiting(jiff::Timestamp::UNIX_EPOCH), "waiting")]
#[case::other(Class::Other, "other")]
#[case::not_used(Class::NotUsed, "not_used")]
fn word(#[case] class: Class, #[case] want: &str) {
    assert_eq!(class.word(), want);
}

#[rstest]
#[case::refused(Class::Refused, true)]
#[case::timeout(Class::Timeout, true)]
#[case::dns(Class::Dns, true)]
#[case::not_used(Class::NotUsed, true)]
#[case::not_found(Class::NotFound, false)]
#[case::waiting(Class::Waiting(jiff::Timestamp::UNIX_EPOCH), false)]
#[case::other(Class::Other, false)]
#[case::tls(Class::Tls(TlsFault::Other), false)]
#[case::auth(Class::Auth, false)]
#[case::permission(Class::Permission, false)]
fn cured_by_waiting(#[case] class: Class, #[case] want: bool) {
    assert_eq!(class.cured_by_waiting(), want);
}

#[rstest]
#[case::refused(Class::Refused, true)]
#[case::timeout(Class::Timeout, true)]
#[case::dns(Class::Dns, true)]
#[case::not_used(Class::NotUsed, true)]
#[case::not_found(Class::NotFound, true)]
#[case::waiting(Class::Waiting(jiff::Timestamp::UNIX_EPOCH), true)]
#[case::other(Class::Other, true)]
#[case::tls(Class::Tls(TlsFault::Other), false)]
#[case::auth(Class::Auth, false)]
#[case::permission(Class::Permission, false)]
fn cured_by_waiting_gated(#[case] class: Class, #[case] want: bool) {
    assert_eq!(class.cured_by_waiting_gated(), want);
}
