//! `CertSource::from_tls`: a pair of files, a pair of secrets or a generated certificate.

use rstest::rstest;
use semaffore_config::Tls;
use semaffore_http::{CertSource, PemSecretError};
use semaffore_testhelpers::word_of;

/// The environment of the rows: a certificate and a key of plain words.
fn var(name: &str) -> Option<String> {
    match name {
        "CERT" => Some(word_of("cert text")),
        "KEY" => Some(word_of("key text")),
        _ => None,
    }
}

/// What a row reads of a source.
fn shown(source: &CertSource) -> String {
    match source {
        CertSource::Files {
            cert_file,
            key_file,
        } => format!("files {} {}", cert_file.display(), key_file.display()),
        CertSource::Pem { cert, .. } => {
            format!("secrets of {} bytes", cert.len())
        }
        CertSource::SelfSigned(spec) => {
            format!("generated for {:?} and {:?}", spec.bind_host, spec.hosts)
        }
    }
}

#[rstest]
#[case::files("{certFile: a, keyFile: b}", Ok("files a b".to_owned()))]
#[case::secrets(
    "{cert: {fromEnv: CERT}, key: {fromEnv: KEY}}",
    Ok(format!("secrets of {} bytes", word_of("cert text").len()))
)]
#[case::a_secret_that_is_not_set("{cert: {fromEnv: CERT}, key: {fromEnv: NONE}}", Err("key"))]
#[case::generated("{selfSigned: {hosts: [relay.local]}}", Ok("generated for \"::1\" and [\"relay.local\"]".to_owned()))]
#[tokio::test]
async fn from_tls(#[case] yaml: &str, #[case] want: Result<String, &str>) {
    let block: Tls = semaffore_config::yaml::from_str(yaml).unwrap();
    let got = CertSource::from_tls(&block, 0, "[::1]:1", &var, false)
        .await
        .map(|source| shown(&source))
        .map_err(|PemSecretError { key, .. }| key);
    assert_eq!(got, want);
}
