//! The `tls` block and the protocols of a listener load with semaphore's validation and error texts, for the main and the
//! ops listener alike; the unix socket keys of `server` stay refused by their key path (never a value).

use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError};

/// An ops listener comes with the api listener that the file needs.
fn listener(role: &str, extra: &str) -> Result<Bootstrap, ConfigError> {
    let api = if role == "ops" {
        "    - {name: b, address: \"127.0.0.1:8081\"}\n"
    } else {
        ""
    };
    semaffore_testhelpers::bootstrap(
        &include_str!("../../fixtures/listener_tls_01.txt")
            .replace("@role@", role)
            .replace("@extra@", extra)
            .replace("@api@", api),
    )
}

fn refused_key(result: Result<Bootstrap, ConfigError>) -> Option<String> {
    match result {
        Err(ConfigError::NotSupported { key }) => Some(key),
        Err(other) => Some(format!("other error: {other}")),
        Ok(_) => None,
    }
}

#[rstest]
#[case::self_signed("tls: {selfSigned: {hosts: [localhost, 10.0.0.1, \"*.example.com\"]}}")]
#[case::empty_tls_block("tls: {}")]
#[case::certificate_files("tls: {certFile: a.pem, keyFile: b.pem}")]
#[case::certificate_references("tls: {cert: {fromEnv: C}, key: {fromEnvB64: K}}")]
#[case::minimum_version_1_3("tls: {minVersion: \"1.3\"}")]
#[case::empty_minimum_version_is_the_default("tls: {minVersion: \"\"}")]
#[case::minimum_version_1_2("tls: {minVersion: \"1.2\"}")]
#[case::h2_alone_is_tls_with_a_generated_certificate("protocols: [http1, h2]")]
#[case::tls_with_h2("protocols: [h2], tls: {selfSigned: {}}")]
#[case::h2_with_files("protocols: [h2], tls: {certFile: a.pem, keyFile: b.pem}")]
fn from_yaml_with_a_main_or_ops_listener_with_tls_loads(
    #[case] extra: &str,
    #[values("api", "ops")] role: &str,
) {
    assert_eq!(refused_key(listener(role, extra)), None);
}

#[rstest]
#[case::files_and_references(
    "tls: {certFile: a.pem, keyFile: b.pem, cert: {fromEnv: C}, key: {fromEnv: K}}",
    "server.listeners[0].tls: one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate"
)]
#[case::cert_file_without_key_file(
    "tls: {certFile: a.pem}",
    "server.listeners[0].tls.keyFile: certFile and keyFile go together"
)]
#[case::key_file_without_cert_file(
    "tls: {keyFile: a.pem}",
    "server.listeners[0].tls.certFile: certFile and keyFile go together"
)]
#[case::cert_without_key(
    "tls: {cert: {fromEnv: C}}",
    "server.listeners[0].tls.key: cert and key go together"
)]
#[case::key_without_cert(
    "tls: {key: {fromEnv: K}}",
    "server.listeners[0].tls.cert: cert and key go together"
)]
#[case::cert_from_a_file(
    "tls: {cert: {fromFile: c.pem}, key: {fromFile: k.pem}}",
    "server.listeners[0].tls.cert: fromFile is not accepted here: use certFile and keyFile, which are read again when the files change"
)]
#[case::self_signed_with_files(
    "tls: {certFile: a.pem, keyFile: b.pem, selfSigned: {}}",
    "server.listeners[0].tls.selfSigned: only without certFile, keyFile, cert and key"
)]
#[case::bad_host(
    "tls: {selfSigned: {hosts: [\"bad host\"]}}",
    "server.listeners[0].tls.selfSigned.hosts[0]: expected a DNS name or an IP address"
)]
#[case::bad_minimum_version(
    "tls: {minVersion: \"1.1\"}",
    "server.listeners[0].tls.minVersion: expected one of: 1.2, 1.3"
)]
#[case::h2c_with_tls(
    "protocols: [h2c], tls: {}",
    "server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)"
)]
#[case::h2c_with_h2(
    "protocols: [h2c, h2]",
    "server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)"
)]
#[case::duplicate_protocol(
    "protocols: [http1, http1]",
    "server.listeners[0].protocols[1]: same protocol as protocols[0]"
)]
#[case::secret_with_two_forms(
    "tls: {cert: {fromEnv: C, fromEnvB64: D}, key: {fromEnv: K}}",
    "server.listeners[0].tls.cert: a secret takes exactly one of fromEnv, fromEnvB64, fromFile"
)]
#[case::secret_with_an_empty_and_a_filled_form(
    "tls: {cert: {fromEnv: \"\", fromEnvB64: D}, key: {fromEnv: K}}",
    "server.listeners[0].tls.cert: a secret takes exactly one of fromEnv, fromEnvB64, fromFile"
)]
#[case::too_many_hosts(
    "tls: {selfSigned: {hosts: [a1,a2,a3,a4,a5,a6,a7,a8,a9,b1,b2,b3,b4,b5,b6,b7,b8,b9,c1,c2,c3,c4,c5,c6,c7,c8,c9,d1,d2,d3,d4,d5,d6]}}",
    "server.listeners[0].tls.selfSigned.hosts: expected at most 32 hosts"
)]
fn from_yaml_with_a_bad_tls_setting_is_refused_with_its_key_and_reason(
    #[case] extra: &str,
    #[case] want: &str,
    #[values("api", "ops")] role: &str,
) {
    let text = listener(role, extra).err().map(|e| e.to_string());
    assert_eq!(text.as_deref(), Some(want));
}

#[rstest]
#[case::no_block("")]
#[case::http1("protocols: [http1]")]
#[case::h2c("protocols: [h2c]")]
fn from_yaml_with_a_listener_without_tls_loads(
    #[case] extra: &str,
    #[values("api", "ops")] role: &str,
) {
    assert_eq!(refused_key(listener(role, extra)), None);
}

#[rstest]
fn from_yaml_with_the_text_names_the_key_and_no_value() {
    let error = listener("ops", "tls: {key: {fromEnv: SECRET_NAME_MARKER}}").err();
    let text = error.map_or_default(|e| e.to_string());
    assert!(text.contains("server.listeners[0].tls.cert"), "{text}");
    assert!(!text.contains("SECRET_NAME_MARKER"), "{text}");
}

#[rstest]
#[case::unix_socket("unixSocketPath: /run/a.sock", "server.unixSocketPath")]
#[case::unix_socket_mode("unixSocketMode: \"0660\"", "server.unixSocketMode")]
fn from_yaml_with_server_keys_this_relay_does_not_serve_are_refused(
    #[case] yaml: &str,
    #[case] key: &str,
) {
    let result = semaffore_testhelpers::bootstrap(&format!("version: 2\nserver:\n  {yaml}\n"));
    assert_eq!(refused_key(result).as_deref(), Some(key));
}
