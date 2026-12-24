//! The wiring of the `tls` block and the protocol `h2` of a listener: which listeners get a certificate, and what a
//! certificate that cannot be loaded says at the start.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use from_bootstrap::from_bootstrap;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use semaffore::wire::WireError;
use semaffore_config::Bootstrap;
use semaffore_http::listen::{DEFAULT_DRAIN, Limits, TlsListener, serve_tls};
use semaffore_http::tls::TlsError;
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

#[tokio::test]
async fn only_a_listener_with_tls_or_h2_gets_a_certificate() {
    struct Case {
        name: &'static str,
        api: &'static str,
        ops: &'static str,
        want: (bool, bool),
        http2: bool,
    }
    let cases = [
        Case {
            name: "cleartext",
            api: "protocols: [http1]",
            ops: "",
            want: (false, false),
            http2: false,
        },
        Case {
            name: "h2 alone: generated certificate",
            api: "protocols: [http1, h2]",
            ops: "",
            want: (true, false),
            http2: true,
        },
        Case {
            name: "empty tls block",
            api: "tls: {}",
            ops: "",
            want: (true, false),
            http2: false,
        },
        Case {
            name: "ops with tls, api without",
            api: "",
            ops: "tls: {selfSigned: {hosts: [localhost]}}",
            want: (false, true),
            http2: false,
        },
    ];
    for case in cases {
        let parts = from_bootstrap(&bootstrap(case.api, case.ops), &|_| None)
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", case.name));
        assert_eq!(
            (parts.main_tls.is_some(), parts.ops_tls.is_some()),
            case.want,
            "{}",
            case.name
        );
        assert_eq!(
            parts
                .main_tls
                .as_ref()
                .is_some_and(semaffore_http::tls::Identity::http2),
            case.http2,
            "{}",
            case.name
        );
        let listeners = parts.settings.certificates.snapshot();
        assert_eq!(
            listeners.len(),
            usize::from(case.want.0) + usize::from(case.want.1),
            "{}",
            case.name
        );
    }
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
    let unset = bootstrap(
        "tls: {cert: {fromEnv: SEMAFFORE_TEST_UNSET_CERT}, key: {fromEnvB64: SEMAFFORE_TEST_UNSET_KEY}}",
        "",
    );
    let text = from_bootstrap(&unset, &|_| None)
        .await
        .err()
        .map(|e| e.to_string());
    assert_eq!(
        text.as_deref(),
        Some(
            "server.listeners[0].tls: cert: environment variable SEMAFFORE_TEST_UNSET_CERT is not set"
        )
    );
    // a secret written where the name belongs: the name is told, cut
    let name = "A".repeat(64);
    let long = bootstrap(
        &format!("tls: {{cert: {{fromEnv: {name}zqmarkerqz}}, key: {{fromEnv: B}}}}"),
        "",
    );
    let text = from_bootstrap(&long, &|_| None)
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
        Limits::api(false, DEFAULT_DRAIN),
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

#[tokio::test]
async fn a_pair_from_the_environment_is_served() {
    let (cert, key) = pair();
    let want = CertificateDer::from_pem_slice(cert.as_bytes())
        .expect("pem")
        .as_ref()
        .to_vec();
    let plain = "tls: {cert: {fromEnv: C}, key: {fromEnv: K}}";
    let encoded = "tls: {cert: {fromEnvB64: C}, key: {fromEnvB64: K}}";
    // the forms semaphore's `decodeBase64` takes
    let cases = [
        ("fromEnv", plain, cert.clone(), key.clone()),
        (
            "fromEnvB64",
            encoded,
            STANDARD.encode(&cert),
            STANDARD.encode(&key),
        ),
        (
            "fromEnvB64 in lines",
            encoded,
            wrapped(&cert),
            wrapped(&key),
        ),
        (
            "fromEnvB64, URL alphabet without padding",
            encoded,
            URL_SAFE_NO_PAD.encode(&cert),
            URL_SAFE_NO_PAD.encode(&key),
        ),
    ];
    for (name, tls, cert_value, key_value) in cases {
        let env = HashMap::from([("C", cert_value), ("K", key_value)]);
        assert_eq!(presented(tls, env, &cert).await, want, "{name}");
    }
}

#[tokio::test]
async fn a_value_of_the_pair_that_cannot_be_used_ends_the_start() {
    let (cert, key) = pair();
    let not_base64 = "environment variable C is not valid base64";
    let empty = "environment variable C is empty";
    let cases = [
        ("not base64", "fromEnvB64", "!!!".to_owned(), not_base64),
        ("bad padding", "fromEnvB64", "YWI=Y".to_owned(), not_base64),
        ("empty", "fromEnv", String::new(), empty),
        ("white space", "fromEnv", " \n".to_owned(), empty),
        ("empty, encoded", "fromEnvB64", String::new(), empty),
        (
            "white space, encoded",
            "fromEnvB64",
            STANDARD.encode(" \n"),
            empty,
        ),
    ];
    for (name, form, value, want) in cases {
        for (at, other) in [("cert", &key), ("key", &cert)] {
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
            assert_eq!(
                text,
                Some(format!("server.listeners[0].tls: {at}: {want}")),
                "{name} {at}"
            );
        }
    }
}
