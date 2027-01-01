//! `Listener::tls_block`, `Listener::generates_certificate` and `Server::api_address`.

use rstest::rstest;
use semaffore_config::{Listener, Role, Server};

/// The block alone: a load refuses some of what a row asks about.
fn server(listeners: &str) -> Server {
    semaffore_config::yaml::from_str(&format!("{{listeners: [{listeners}]}}")).unwrap()
}

fn listener(keys: &str) -> Listener {
    let server = server(&format!("{{name: main, address: ':1'{keys}}}"));
    server.listener(Role::Api).unwrap().1.clone()
}

#[rstest]
#[case::no_tls("", None)]
#[case::h2_alone(", protocols: [h2]", Some(false))]
#[case::a_tls_block(", tls: {certFile: a, keyFile: b}", Some(true))]
fn tls_block(#[case] keys: &str, #[case] names_files: Option<bool>) {
    let got = listener(keys)
        .tls_block()
        .map(|tls| tls.cert_file.is_some());
    assert_eq!(got, names_files);
}

#[rstest]
#[case::no_tls_block("", true)]
#[case::an_empty_block(", tls: {}", true)]
#[case::a_pair_of_files(", tls: {certFile: a, keyFile: b}", false)]
#[case::a_pair_of_secrets(", tls: {cert: {fromEnv: C}, key: {fromEnv: K}}", false)]
fn generates_certificate(#[case] keys: &str, #[case] want: bool) {
    assert_eq!(listener(keys).generates_certificate(), want);
}

#[rstest]
#[case::no_listener("", Some(":1031"))]
#[case::only_ops("{name: o, role: ops, address: ':2'}", Some(":1031"))]
#[case::one(
    "{name: a, address: ':1'}, {name: o, role: ops, address: ':2'}",
    Some(":1")
)]
#[case::two("{name: a, address: ':1'}, {name: b, address: ':2'}", None)]
fn api_address(#[case] listeners: &str, #[case] want: Option<&str>) {
    assert_eq!(server(listeners).api_address(), want);
}
