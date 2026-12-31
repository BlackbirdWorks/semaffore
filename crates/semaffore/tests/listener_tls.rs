//! The wiring of the `tls` block and the protocol `h2` of a listener: which listeners get a certificate, and what a
//! certificate that cannot be loaded says at the start.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use from_bootstrap::from_bootstrap;
use rstest::rstest;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use semaffore::wire::WireError;
use semaffore_config::Bootstrap;
use semaffore_http::TlsError;
use semaffore_http::{DEFAULT_DRAIN, ListenLimits, TlsListener, serve_tls};
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION, ManualWaiter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

#[cfg(test)]
fn bootstrap(api: &str, ops: &str) -> Bootstrap {
    let api_port = semaffore_testhelpers::free_port();
    let ops_port = semaffore_testhelpers::free_port();
    let ops_listener = if ops.is_empty() {
        String::new()
    } else {
        format!("    - {{name: o, role: ops, address: \"127.0.0.2:{ops_port}\", {ops}}}\n")
    };
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n    - {{name: a, address: \"127.0.0.1:{api_port}\", {api}}}\n{ops_listener}"
    ))
    .expect("bootstrap")
}

#[rstest]
#[case::cleartext("protocols: [http1]", "", (false, false), false)]
#[case::h2_alone_generated_certificate("protocols: [http1, h2]", "", (true, false), true)]
#[case::empty_tls_block("tls: {}", "", (true, false), false)]
#[case::ops_with_tls_api_without("", "tls: {selfSigned: {hosts: [localhost]}}", (false, true), false)]
#[tokio::test]
async fn only_a_listener_with_tls_or_h2_gets_a_certificate(
    #[case] api: &str,
    #[case] ops: &str,
    #[case] want: (bool, bool),
    #[case] http2: bool,
) {
    let parts = from_bootstrap(&bootstrap(api, ops), &|_| None)
        .await
        .unwrap();
    assert_eq!((parts.main_tls.is_some(), parts.ops_tls.is_some()), want);
    assert_eq!(
        parts
            .main_tls
            .as_ref()
            .is_some_and(semaffore_http::Identity::http2),
        http2
    );
    let listeners = parts.settings.certificates.snapshot();
    assert_eq!(
        listeners.len(),
        usize::from(want.0).saturating_add(usize::from(want.1))
    );
}

#[tokio::test]
async fn a_certificate_that_cannot_be_loaded_ends_the_start_with_its_class() {
    let bad = bootstrap(
        "tls: {certFile: /nonexistent/tls.crt, keyFile: /nonexistent/tls.key}",
        "",
    );
    let error = from_bootstrap(&bad, &|_| None).await.err();
    assert!(
        matches!(
            error,
            Some(WireError::Tls(TlsError::Read {
                what: "certificate",
                ..
            }))
        ),
        "{error:?}"
    );
}

/// An unset variable of the pair is named in the refusal.
#[rstest]
#[case::an_unset_variable(
    "tls: {cert: {fromEnv: SEMAFFORE_TEST_UNSET_CERT}, key: {fromEnvB64: SEMAFFORE_TEST_UNSET_KEY}}".to_owned(),
    "SEMAFFORE_TEST_UNSET_CERT".to_owned()
)]
// a secret written where the name of a variable belongs: the name is told, cut
#[case::a_long_name_is_cut(
    format!("tls: {{cert: {{fromEnv: {}zqmarkerqz}}, key: {{fromEnv: B}}}}", "A".repeat(64)),
    "A".repeat(64)
)]
#[tokio::test]
async fn an_unset_variable_of_the_pair_is_named(#[case] tls: String, #[case] name: String) {
    let text = from_bootstrap(&bootstrap(&tls, ""), &|_| None)
        .await
        .err()
        .map(|e| e.to_string());
    assert_eq!(
        text,
        Some(format!(
            "server.listeners[0].tls: cert: environment variable {name} is not set"
        ))
    );
}

/// A certificate for `localhost` and its key, made for this run.
#[cfg(test)]
fn pair() -> (String, String) {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("pair");
    (made.cert.pem(), made.signing_key.serialize_pem())
}

/// Base64 in lines of 76 characters, as `base64` writes it without `-w0`.
#[cfg(test)]
fn wrapped(text: &str) -> String {
    let encoded = STANDARD.encode(text);
    let mut out = String::new();
    for (index, c) in encoded.chars().enumerate() {
        if index > 0 && index % 76 == 0 {
            out.push('\n');
        }
        out.push(c);
    }
    out.push('\n');
    out
}

/// The certificate that the listener made from `tls` presents to a client that trusts `ca` alone.
#[cfg(test)]
async fn presented(tls: &str, env: HashMap<&'static str, String>, ca: &str) -> Vec<u8> {
    let parts = from_bootstrap(&bootstrap(tls, ""), &move |name| env.get(name).cloned())
        .await
        .unwrap_or_else(|e| panic!("{tls}: {e}"));
    let identity = parts.main_tls.expect("identity");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(serve_tls(
        listener,
        axum::Router::new(),
        TlsListener::new(identity, Arc::new(ManualWaiter::new())),
        ListenLimits::api(false, DEFAULT_DRAIN),
        async {
            let _ = stopped.await;
        },
    ));

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ca.as_bytes()).expect("ca"))
        .expect("root");
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    let tcp = TcpStream::connect(address).await.expect("connect");
    let stream = tokio_rustls::TlsConnector::from(Arc::new(client))
        .connect(ServerName::try_from("localhost").expect("name"), tcp)
        .await
        .expect("handshake");
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|chain| chain.first())
        .map(|der| der.as_ref().to_vec())
        .expect("peer certificate");
    drop(stream);
    let _ = stop.send(());
    task.await.expect("task").expect("listener");
    certificate
}

fn as_written(text: &str) -> String {
    text.to_owned()
}

fn standard(text: &str) -> String {
    STANDARD.encode(text)
}

fn url_safe(text: &str) -> String {
    URL_SAFE_NO_PAD.encode(text)
}

const PLAIN: &str = "tls: {cert: {fromEnv: C}, key: {fromEnv: K}}";
const ENCODED: &str = "tls: {cert: {fromEnvB64: C}, key: {fromEnvB64: K}}";

// the forms semaphore's `decodeBase64` takes
#[rstest]
#[case::from_env(PLAIN, as_written)]
#[case::from_env_b64(ENCODED, standard)]
#[case::from_env_b64_in_lines(ENCODED, wrapped)]
#[case::from_env_b64_url_alphabet_without_padding(ENCODED, url_safe)]
#[tokio::test]
async fn a_pair_from_the_environment_is_served(
    #[case] tls: &str,
    #[case] written: fn(&str) -> String,
) {
    let (cert, key) = pair();
    let want = CertificateDer::from_pem_slice(cert.as_bytes())
        .expect("pem")
        .as_ref()
        .to_vec();
    let env = HashMap::from([("C", written(&cert)), ("K", written(&key))]);
    assert_eq!(presented(tls, env, &cert).await, want);
}

const NOT_BASE64: &str = "environment variable C is not valid base64";
const EMPTY: &str = "environment variable C is empty";

/// `at` is the half of the pair that holds `value`, the other half is as it was made.
#[rstest]
#[case::not_base64("fromEnvB64", "!!!".to_owned(), NOT_BASE64)]
#[case::bad_padding("fromEnvB64", format!("{}Y", STANDARD.encode("ab")), NOT_BASE64)]
#[case::empty("fromEnv", String::new(), EMPTY)]
#[case::white_space("fromEnv", " \n".to_owned(), EMPTY)]
#[case::empty_encoded("fromEnvB64", String::new(), EMPTY)]
#[case::white_space_encoded("fromEnvB64", STANDARD.encode(" \n"), EMPTY)]
#[tokio::test]
async fn a_value_of_the_pair_that_cannot_be_used_ends_the_start(
    #[case] form: &str,
    #[case] value: String,
    #[case] want: &str,
    #[values("cert", "key")] at: &str,
) {
    let (cert, key) = pair();
    let other = if at == "cert" { &key } else { &cert };
    let tls = if at == "cert" {
        format!("tls: {{cert: {{{form}: C}}, key: {{fromEnv: O}}}}")
    } else {
        format!("tls: {{cert: {{fromEnv: O}}, key: {{{form}: C}}}}")
    };
    let env = HashMap::from([("C", value.clone()), ("O", other.clone())]);
    let text = from_bootstrap(&bootstrap(&tls, ""), &move |n| env.get(n).cloned())
        .await
        .err()
        .map(|e| e.to_string());
    assert_eq!(text, Some(format!("server.listeners[0].tls: {at}: {want}")));
}
