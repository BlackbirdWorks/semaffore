//! `web_origin` (semaphore `pkgs/weborigin`, the same rows) and the rules of `server.ops.swagger`.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Bootstrap, OriginError, Overrides, PublicUrl};

#[rstest]
#[case::name("https://flags.example.com/base/", Ok("https://flags.example.com"))]
#[case::one_label("http://relay:1031", Ok("http://relay:1031"))]
#[case::upper_case("HTTP://Flags.Example.COM:80", Ok("http://flags.example.com:80"))]
#[case::punycode("https://xn--bcher-kva.example", Ok("https://xn--bcher-kva.example"))]
#[case::ipv4("http://192.0.2.10:65535", Ok("http://192.0.2.10:65535"))]
#[case::leading_zero_in_the_port("http://relay:080", Ok("http://relay:80"))]
#[case::address_with_zero_parts("http://10.0.0.1", Ok("http://10.0.0.1"))]
#[case::letters_after_0x("http://flags.0xg", Ok("http://flags.0xg"))]
#[case::number_before_the_last_label("http://0x1.example", Ok("http://0x1.example"))]
#[case::digits_and_letters_in_the_last_label("http://flags.1a", Ok("http://flags.1a"))]
#[case::no_scheme("flags.example.com", Err(OriginError::Url))]
#[case::other_scheme("ftp://flags.example.com", Err(OriginError::Url))]
#[case::user_info("https://user@flags.example.com", Err(OriginError::UserInfo))]
#[case::fragment("https://flags.example.com/#a", Err(OriginError::Query))]
#[case::query("https://flags.example.com/?a=b", Err(OriginError::Query))]
#[case::ipv6("http://[2001:db8::1]", Err(OriginError::Ipv6))]
#[case::number_that_is_no_address("http://999.1.1.1", Err(OriginError::Host))]
#[case::hexadecimal_last_label("http://flags.0x1", Err(OriginError::Host))]
#[case::upper_case_hexadecimal_last_label("http://flags.0XaF", Err(OriginError::Host))]
#[case::empty_hexadecimal_last_label("http://flags.0x", Err(OriginError::Host))]
#[case::hexadecimal_host("http://0x7f000001", Err(OriginError::Host))]
#[case::hexadecimal_address_part("http://192.0.2.0xa", Err(OriginError::Host))]
#[case::huge_number_as_last_label("http://flags.1234567890123456789012345", Err(OriginError::Host))]
#[case::octal_looking_last_label("http://flags.09", Err(OriginError::Host))]
#[case::address_with_a_leading_zero("http://192.0.2.010", Err(OriginError::Host))]
#[case::address_of_three_parts("http://192.0.2", Err(OriginError::Host))]
#[case::address_of_five_parts("http://1.192.0.2.10", Err(OriginError::Host))]
#[case::empty_label("http://a..b", Err(OriginError::Host))]
#[case::trailing_dot("http://example.com.", Err(OriginError::Host))]
#[case::leading_hyphen("http://-a.example.com", Err(OriginError::Host))]
#[case::underscore("http://a_b.example.com", Err(OriginError::Host))]
#[case::hyphens_in_third_place("http://ab--c.example.com", Err(OriginError::Host))]
#[case::encoded_letters("http://b%C3%BCcher.example", Err(OriginError::Host))]
#[case::kelvin_sign_in_the_host("http://\u{212A}.com", Err(OriginError::Host))]
#[case::dotted_capital_i_in_the_host("http://\u{130}.com", Err(OriginError::Host))]
#[case::empty_port("http://relay:", Err(OriginError::Port))]
#[case::port_zero("http://relay:0", Err(OriginError::Port))]
#[case::port_too_large("http://relay:65536", Err(OriginError::Port))]
#[case::two_colons("http://a:b:80", Err(OriginError::Url))]
#[case::backslash("http://relay\\path", Err(OriginError::Url))]
#[case::leading_space(" http://relay", Err(OriginError::Url))]
#[case::bad_escape_in_path("http://relay/a%zz", Err(OriginError::Url))]
#[case::short_escape_in_path("http://relay/a%4", Err(OriginError::Url))]
fn web_origin(#[case] raw: &str, #[case] want: Result<&str, OriginError>) {
    assert_eq!(semaffore_config::web_origin(raw), want.map(str::to_owned));
}

#[rstest]
#[case::a_url_with_a_path("https://Flags.example.com/base", Ok(("https://Flags.example.com/base", "https://flags.example.com")))]
#[case::a_port("HTTP://relay:080", Ok(("HTTP://relay:080", "http://relay:80")))]
#[case::no_scheme("flags.example.com", Err(OriginError::Url))]
#[case::user_info("https://user@flags.example.com", Err(OriginError::UserInfo))]
#[case::query("https://flags.example.com/?a=b", Err(OriginError::Query))]
fn new(#[case] written: &str, #[case] want: Result<(&str, &str), OriginError>) {
    let url = PublicUrl::new(written);
    let got = url.as_ref().map(|url| (url.as_str(), url.origin()));
    assert_eq!(got, want.as_ref().map(|pair| *pair));
}

#[rstest]
#[case::as_written_in_upper_case("HTTPS://Flags.Example.com/Base/")]
#[case::no_path("http://relay")]
#[case::a_default_port_stays("https://flags.example.com:443")]
fn as_str(#[case] written: &str) {
    assert_eq!(
        PublicUrl::new(written).map(|url| url.as_str().to_owned()),
        Ok(written.to_owned())
    );
}

#[rstest]
#[case::lower_case_without_the_path("HTTPS://Flags.Example.com/Base/", "https://flags.example.com")]
#[case::a_port_stays("https://flags.example.com:443", "https://flags.example.com:443")]
#[case::ipv4("http://192.0.2.10/a", "http://192.0.2.10")]
fn origin(#[case] written: &str, #[case] want: &str) {
    assert_eq!(
        PublicUrl::new(written).map(|url| url.origin().to_owned()),
        Ok(want.to_owned())
    );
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
