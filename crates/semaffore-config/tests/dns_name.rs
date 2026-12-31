//! The DNS names of certificates.

use rstest::rstest;
use semaffore_config::is_dns_name;

#[rstest]
#[case::one_label("relay", true)]
#[case::three_labels("a-1.example.com", true)]
#[case::the_longest_label(&"a".repeat(63), true)]
#[case::a_label_too_long(&"a".repeat(64), false)]
#[case::the_longest_name(&format!("{}a", "a.".repeat(126)), true)]
#[case::a_name_too_long(&format!("{}ab", "a.".repeat(126)), false)]
#[case::empty("", false)]
#[case::an_empty_label("a..b", false)]
#[case::a_trailing_dot("a.", false)]
#[case::a_leading_hyphen("-a", false)]
#[case::a_trailing_hyphen("a-", false)]
#[case::a_wildcard("*.example.com", false)]
#[case::an_underscore("a_b", false)]
#[case::beyond_ascii("é", false)]
fn a_dns_name(#[case] host: &str, #[case] want: bool) {
    assert_eq!(is_dns_name(host), want);
}
