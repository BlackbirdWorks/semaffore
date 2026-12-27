//! Every place a secret comes from hands it to the scrubber: the relay is wired from a bootstrap file and an
//! environment as at its start, and the scrubber is asked for each value.
#![cfg(test)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use semaffore::app::hold_exporter_secrets;
use semaffore::wire::from_bootstrap_scrubbed;
use semaffore_config::{Bootstrap, Connection, Overrides};
use semaffore_core::{Scrubber, decode_base64};
use semaffore_otel::Variables;
use semaffore_testhelpers::{ManualWaiter, wait_until};
use semaffore_valkey::{GlideOptions, RetryWaiter, ValkeyStore};

/// `zq-env-pass-01`
const VALKEY_ENV_B64: &str = "enEtZW52LXBhc3MtMDE=";
/// `zq-file-pass-02`
const VALKEY_FILE_B64: &str = "enEtZmlsZS1wYXNzLTAy";
/// `zq-next-pass-03`
const VALKEY_NEXT_B64: &str = "enEtbmV4dC1wYXNzLTAz";
/// `zq-key-id-05`
const S3_ID_B64: &str = "enEta2V5LWlkLTA1";
/// `zq-signing-06`
const S3_SIGNING_B64: &str = "enEtc2lnbmluZy0wNg==";
/// `zq-session-07`
const S3_SESSION_B64: &str = "enEtc2Vzc2lvbi0wNw==";
/// `zq-external-08`
const EXTERNAL_B64: &str = "enEtZXh0ZXJuYWwtMDg=";
/// `zq-chain-id-10`
const AWS_ID_B64: &str = "enEtY2hhaW4taWQtMTA=";
/// `zq-chain-key-11`
const AWS_SIGNING_B64: &str = "enEtY2hhaW4ta2V5LTEx";
/// `zq-chain-session-12`
const AWS_SESSION_B64: &str = "enEtY2hhaW4tc2Vzc2lvbi0xMg==";
/// `zq-container-13`
const AWS_CONTAINER_B64: &str = "enEtY29udGFpbmVyLTEz";
/// `zq-proxy-pass-14`
const PROXY_B64: &str = "enEtcHJveHktcGFzcy0xNA==";
/// `zq-admin-key-15`
const ADMIN_B64: &str = "enEtYWRtaW4ta2V5LTE1";
/// `zq-admin-ref-16`
const ADMIN_REF_B64: &str = "enEtYWRtaW4tcmVmLTE2";
/// `zq-collector-17`
const HEADER_B64: &str = "enEtY29sbGVjdG9yLTE3";
/// `zq-otel-url-18`
const OTEL_URL_B64: &str = "enEtb3RlbC11cmwtMTg=";

fn plain(base64: &str) -> String {
    decode_base64(base64).unwrap()
}

/// A proxy or endpoint URL with `password` in it, put together so that no line here reads as one.
fn url_with(password: &str) -> String {
    let scheme = "http://";
    format!("{scheme}u:{password}@127.0.0.1:1")
}

/// A certificate and key, and the second line of the key: what a panic could quote.
fn pair() -> (String, String, String) {
    let signed = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let key = signed.signing_key.serialize_pem();
    let line = key.lines().nth(1).unwrap().to_owned();
    (signed.cert.pem(), key, line)
}

fn connections(dir: &Path) -> String {
    let at = dir.display();
    format!(
        "connections:
  files: {{type: file, path: {at}}}
  env: {{type: valkey, addresses: ['127.0.0.1:1'], password: {{fromEnv: VALKEY}}}}
  file: {{type: valkey, addresses: ['127.0.0.1:1'], password: {{fromFile: {at}/password}}}}
  static:
    type: s3
    region: r
    bucket: b
    endpoint: 'http://127.0.0.1:1'
    credentials:
      type: static
      accessKeyId: {{fromEnv: ID}}
      secretAccessKey: {{fromEnv: SIGNING}}
      sessionToken: {{fromEnv: SESSION}}
  assumed:
    type: s3
    region: r
    bucket: b
    credentials:
      type: assumeRole
      roleArn: arn:aws:iam::000000000000:role/reader
      externalId: {{fromEnv: EXTERNAL}}
"
    )
}

/// Every configured value and where it comes from; the two lines are of the TLS keys.
fn configured(env_line: String, file_line: String) -> Vec<(&'static str, String)> {
    vec![
        (
            "valkey password from the environment",
            plain(VALKEY_ENV_B64),
        ),
        ("valkey password from a file", plain(VALKEY_FILE_B64)),
        ("S3 access key id", plain(S3_ID_B64)),
        ("S3 secret access key", plain(S3_SIGNING_B64)),
        ("S3 session token", plain(S3_SESSION_B64)),
        ("external id", plain(EXTERNAL_B64)),
        ("AWS_ACCESS_KEY_ID", plain(AWS_ID_B64)),
        ("AWS_SECRET_ACCESS_KEY", plain(AWS_SIGNING_B64)),
        ("AWS_SESSION_TOKEN", plain(AWS_SESSION_B64)),
        (
            "AWS_CONTAINER_AUTHORIZATION_TOKEN",
            plain(AWS_CONTAINER_B64),
        ),
        ("proxy password", plain(PROXY_B64)),
        ("admin key", plain(ADMIN_B64)),
        ("admin key from a reference", plain(ADMIN_REF_B64)),
        ("a line of the TLS key from the environment", env_line),
        ("a line of the TLS key file", file_line),
        ("OTLP header value", plain(HEADER_B64)),
        (
            "password in OTEL_EXPORTER_OTLP_ENDPOINT",
            plain(OTEL_URL_B64),
        ),
    ]
}

#[tokio::test]
async fn every_secret_source_hands_its_value_to_the_scrubber() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("password"), plain(VALKEY_FILE_B64)).unwrap();
    let (cert, env_key, env_line) = pair();
    let (file_cert, file_key, file_line) = pair();
    let (next_cert, next_key, next_line) = pair();
    let cert_file = dir.path().join("cert.pem");
    let key_file = dir.path().join("key.pem");
    std::fs::write(&cert_file, file_cert).unwrap();
    std::fs::write(&key_file, file_key).unwrap();

    let yaml = format!(
        "version: 2
{}flags: {{sources: [{{connection: files, key: a.yaml}}]}}
auth: {{adminKeys: ['{}', {{fromEnv: ADMIN}}]}}
server:
  listeners:
    - {{name: api, address: '127.0.0.1:1', tls: {{cert: {{fromEnv: CERT}}, key: {{fromEnv: KEY}}}}}}
    - {{name: ops, role: ops, address: '127.0.0.1:2', tls: {{certFile: {}, keyFile: {}}}}}
",
        connections(dir.path()),
        plain(ADMIN_B64),
        cert_file.display(),
        key_file.display(),
    );
    let bootstrap = Bootstrap::from_yaml_with(&yaml, &Overrides::default()).unwrap();
    let proxy = url_with(&plain(PROXY_B64));
    let environment = move |name: &str| match name {
        "VALKEY" => Some(plain(VALKEY_ENV_B64)),
        "ID" => Some(plain(S3_ID_B64)),
        "SIGNING" => Some(plain(S3_SIGNING_B64)),
        "SESSION" => Some(plain(S3_SESSION_B64)),
        "EXTERNAL" => Some(plain(EXTERNAL_B64)),
        "AWS_ACCESS_KEY_ID" => Some(plain(AWS_ID_B64)),
        "AWS_SECRET_ACCESS_KEY" => Some(plain(AWS_SIGNING_B64)),
        "AWS_SESSION_TOKEN" => Some(plain(AWS_SESSION_B64)),
        "AWS_CONTAINER_AUTHORIZATION_TOKEN" => Some(plain(AWS_CONTAINER_B64)),
        "HTTPS_PROXY" => Some(proxy.clone()),
        "ADMIN" => Some(plain(ADMIN_REF_B64)),
        "CERT" => Some(cert.clone()),
        "KEY" => Some(env_key.clone()),
        _ => None,
    };
    let scrubber = Scrubber::default();
    let parts = Box::pin(from_bootstrap_scrubbed(
        &bootstrap,
        &environment,
        None,
        &scrubber,
    ))
    .await
    .unwrap();
    let variables = Variables::read(|name| match name {
        "OTEL_EXPORTER_OTLP_HEADERS" => Some(format!("authorization=Bearer {}", plain(HEADER_B64))),
        "OTEL_EXPORTER_OTLP_ENDPOINT" => Some(url_with(&plain(OTEL_URL_B64))),
        _ => None,
    });
    hold_exporter_secrets(&variables, &scrubber);

    let held = |value: &str| scrubber.scrub(value) == "[redacted]";
    let sources = configured(env_line, file_line);
    let got: Vec<_> = sources
        .iter()
        .map(|(name, value)| (*name, held(value)))
        .collect();
    let want: Vec<_> = sources.iter().map(|(name, _)| (*name, true)).collect();
    assert_eq!(got, want);

    // a key file that is replaced is read again
    assert!(!held(&next_line));
    std::fs::write(&cert_file, next_cert).unwrap();
    std::fs::write(&key_file, next_key).unwrap();
    let identity = parts.ops_tls.unwrap();
    let waiter = ManualWaiter::new();
    waiter.tick();
    let looked = wait_until(
        Duration::from_millis(5),
        Duration::from_secs(5),
        async || held(&next_line),
    );
    tokio::select! {
        never = identity.keep_fresh(&waiter, Duration::from_secs(1)) => match never {},
        looked = looked => assert!(looked, "the replaced key file"),
    }
}

// a password file is read again for every client that is made
#[tokio::test]
async fn a_rotated_password_file_is_handed_to_the_scrubber() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("password");
    std::fs::write(&path, plain(VALKEY_FILE_B64)).unwrap();
    let yaml = format!(
        "version: 2
connections:
  files: {{type: file, path: .}}
  v: {{type: valkey, addresses: ['127.0.0.1:1', '127.0.0.1:2'], password: {{fromFile: {}}}}}
flags: {{sources: [{{connection: files, key: a.yaml}}]}}
",
        path.display()
    );
    let bootstrap = Bootstrap::from_yaml_with(&yaml, &Overrides::default()).unwrap();
    let Some(Connection::Valkey(connection)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    let scrubber = Scrubber::default();
    let waiter = Arc::new(ManualWaiter::new());
    let options = GlideOptions {
        retry_waiter: Some(RetryWaiter(Arc::<ManualWaiter>::clone(&waiter))),
        scrubber: scrubber.clone(),
        ..GlideOptions::default()
    };
    let _store = ValkeyStore::connect_with("v", connection, &options, &|_| None)
        .await
        .unwrap();
    let next = plain(VALKEY_NEXT_B64);
    assert_eq!(scrubber.scrub(&next), next);
    std::fs::write(&path, &next).unwrap();
    let read = wait_until(
        Duration::from_millis(5),
        Duration::from_secs(5),
        async || {
            waiter.tick();
            scrubber.scrub(&next) == "[redacted]"
        },
    );
    assert!(read.await, "the next client read the file");
}
