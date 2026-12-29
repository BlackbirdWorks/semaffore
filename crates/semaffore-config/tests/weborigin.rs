//! `web_origin` (semaphore `pkgs/weborigin`, the same rows) and the rules of `server.ops.swagger`.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Bootstrap, OriginError, Overrides, web_origin};

#[rstest]
#[case::name("https://flags.example.com/base/", "https://flags.example.com")]
#[case::one_label("http://relay:1031", "http://relay:1031")]
#[case::upper_case("HTTP://Flags.Example.COM:80", "http://flags.example.com:80")]
#[case::punycode("https://xn--bcher-kva.example", "https://xn--bcher-kva.example")]
#[case::ipv4("http://192.0.2.10:65535", "http://192.0.2.10:65535")]
#[case::leading_zero_in_the_port("http://relay:080", "http://relay:80")]
#[case::address_with_zero_parts("http://10.0.0.1", "http://10.0.0.1")]
#[case::letters_after_0x("http://flags.0xg", "http://flags.0xg")]
#[case::number_before_the_last_label("http://0x1.example", "http://0x1.example")]
#[case::digits_and_letters_in_the_last_label("http://flags.1a", "http://flags.1a")]
fn accepted(#[case] raw: &str, #[case] want: &str) {
    assert_eq!(web_origin(raw), Ok(want.to_owned()));
}

#[rstest]
#[case::no_scheme("flags.example.com", OriginError::Url)]
#[case::other_scheme("ftp://flags.example.com", OriginError::Url)]
#[case::user_info("https://user@flags.example.com", OriginError::UserInfo)]
#[case::fragment("https://flags.example.com/#a", OriginError::Query)]
#[case::query("https://flags.example.com/?a=b", OriginError::Query)]
#[case::ipv6("http://[2001:db8::1]", OriginError::Ipv6)]
#[case::number_that_is_no_address("http://999.1.1.1", OriginError::Host)]
#[case::hexadecimal_last_label("http://flags.0x1", OriginError::Host)]
#[case::upper_case_hexadecimal_last_label("http://flags.0XaF", OriginError::Host)]
#[case::empty_hexadecimal_last_label("http://flags.0x", OriginError::Host)]
#[case::hexadecimal_host("http://0x7f000001", OriginError::Host)]
#[case::hexadecimal_address_part("http://192.0.2.0xa", OriginError::Host)]
#[case::huge_number_as_last_label("http://flags.1234567890123456789012345", OriginError::Host)]
#[case::octal_looking_last_label("http://flags.09", OriginError::Host)]
#[case::address_with_a_leading_zero("http://192.0.2.010", OriginError::Host)]
#[case::address_of_three_parts("http://192.0.2", OriginError::Host)]
#[case::address_of_five_parts("http://1.192.0.2.10", OriginError::Host)]
#[case::empty_label("http://a..b", OriginError::Host)]
#[case::trailing_dot("http://example.com.", OriginError::Host)]
#[case::leading_hyphen("http://-a.example.com", OriginError::Host)]
#[case::underscore("http://a_b.example.com", OriginError::Host)]
#[case::hyphens_in_third_place("http://ab--c.example.com", OriginError::Host)]
#[case::encoded_letters("http://b%C3%BCcher.example", OriginError::Host)]
#[case::kelvin_sign_in_the_host("http://\u{212A}.com", OriginError::Host)]
#[case::dotted_capital_i_in_the_host("http://\u{130}.com", OriginError::Host)]
#[case::empty_port("http://relay:", OriginError::Port)]
#[case::port_zero("http://relay:0", OriginError::Port)]
#[case::port_too_large("http://relay:65536", OriginError::Port)]
#[case::two_colons("http://a:b:80", OriginError::Url)]
#[case::backslash("http://relay\\path", OriginError::Url)]
#[case::leading_space(" http://relay", OriginError::Url)]
#[case::bad_escape_in_path("http://relay/a%zz", OriginError::Url)]
#[case::short_escape_in_path("http://relay/a%4", OriginError::Url)]
fn refused(#[case] raw: &str, #[case] want: OriginError) {
    assert_eq!(web_origin(raw), Err(want));
}

const OPS: &str = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n    - {name: ops, address: \":1032\", role: ops}\n  ops: {swagger: ";
const API: &str = "server:\n  ops: {swagger: ";

fn faults(server: &str, swagger: &str) -> String {
    let text = format!(
        "version: 2\nconnections: {{f: {{type: file, path: d}}}}\nflags: {{sources: [{{connection: f, key: a.yaml}}]}}\n{server}{swagger}}}\n"
    );
    Bootstrap::from_yaml_with(&text, &Overrides::default())
        .map_or_else(|err| err.to_string(), |_| String::new())
}

#[rstest]
#[case::off(API, "{}", "")]
#[case::on(OPS, "{enabled: true}", "")]
#[case::public_url(OPS, "{enabled: true, publicUrl: \"https://flags.example.com\"}", "")]
#[case::no_ops_listener(API, "{enabled: true}", "server.ops.swagger.enabled: needs a listener")]
#[case::url_without_enabled(
    OPS,
    "{publicUrl: \"https://flags.example.com\"}",
    "server.ops.swagger.publicUrl: needs server.ops.swagger.enabled: true"
)]
#[case::refused_url(
    OPS,
    "{enabled: true, publicUrl: \"http://marker_host\"}",
    "server.ops.swagger.publicUrl: the host must be a DNS name"
)]
fn swagger_rules(#[case] server: &str, #[case] swagger: &str, #[case] want: &str) {
    let got = faults(server, swagger);
    assert!(got.contains(want), "{got}");
    assert_eq!(got.is_empty(), want.is_empty(), "{got}");
    assert!(!got.contains("marker_host"), "{got}");
}
