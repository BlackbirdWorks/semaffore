//! The relay's own dial: which roots it trusts and which address it tries. No server or container: the TLS servers
//! are made here, with certificates generated at run time.

#![cfg(test)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use semaffore_config::{Connection, ValkeyConnection};
use semaffore_core::Class;
use semaffore_valkey::{Dial, GlideError, GlideOptions, Roots, SystemRoots};
use semaffore_valkey::{ValkeyBuildError, ValkeyStore, classify_check};
use tokio::net::TcpListener;

const BOUND: Duration = Duration::from_secs(5);

struct Authority {
    cert: rcgen::Certificate,
    key: rcgen::KeyPair,
    params: rcgen::CertificateParams,
}

fn authority(name: &str) -> Authority {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    let cert = params.self_signed(&key).unwrap();
    Authority { cert, key, params }
}

/// A TLS server on a free port whose certificate (for `localhost`) the authority signed.
async fn tls_server(ca: Authority) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf = rcgen::CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &rcgen::Issuer::new(ca.params, ca.key))
        .unwrap();
    let chain = vec![leaf.der().clone()];
    let key = PrivateKeyDer::try_from(leaf_key.serialize_der()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                drop(acceptor.accept(stream).await);
            });
        }
    });
    (address, task)
}

fn dial_of(address: SocketAddr, roots: Option<Roots>) -> Dial {
    Dial::of(&[("localhost".to_owned(), address.port())], roots, BOUND).unwrap()
}

async fn class_at(dial: &Dial, address: SocketAddr) -> Option<Class> {
    dial.class_with(async move { Ok(vec![address]) }).await
}

fn system_of(ca: &Authority) -> SystemRoots {
    SystemRoots::from(vec![ca.cert.der().clone()])
}

/// The system trusts the public style authority; the bundle holds the private one.
#[rstest]
#[case::both_reach_the_public_server(true, true, false, None)]
#[case::both_reach_the_private_server(true, true, true, None)]
#[case::the_system_roots_alone_do_not_trust_the_private_server(true, false, true, Some(Class::Tls))]
#[case::the_bundle_alone_does_not_trust_the_public_server(false, true, false, Some(Class::Tls))]
#[tokio::test]
async fn the_bundle_is_trusted_in_addition_to_the_system_roots(
    #[case] system_roots: bool,
    #[case] bundled: bool,
    #[case] private_server: bool,
    #[case] want: Option<Class>,
) {
    let public = authority("a public style ca");
    let private = authority("a private ca");
    let system = if system_roots {
        system_of(&public)
    } else {
        SystemRoots::from(Vec::new())
    };
    let bundle = bundled.then(|| private.cert.pem().into_bytes());
    let (address, server) = tls_server(if private_server { private } else { public }).await;
    let dial = dial_of(address, Some(Roots::new(system, bundle)));
    assert_eq!(class_at(&dial, address).await, want);
    server.abort();
}

#[tokio::test]
async fn the_client_gets_the_system_roots_and_the_bundle_as_one_set() {
    let public = authority("a public style ca");
    let private = authority("a private ca");
    let roots = Roots::new(system_of(&public), Some(private.cert.pem().into_bytes()));
    let parsed: Vec<CertificateDer<'static>> = roots
        .pems()
        .iter()
        .flat_map(|pem| CertificateDer::pem_slice_iter(pem).map(Result::unwrap))
        .collect();
    assert_eq!(
        parsed,
        vec![public.cert.der().clone(), private.cert.der().clone()]
    );
}

#[tokio::test]
async fn a_name_with_a_dead_and_a_live_address_connects_to_the_live_one() {
    let live = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_address = live.local_addr().unwrap();
    let dead_address = {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        closed.local_addr().unwrap()
    };
    let dial = dial_of(live_address, None);
    let both = dial
        .class_with(async move { Ok(vec![dead_address, live_address]) })
        .await;
    assert_eq!(both, None, "the dead address first");
    assert_eq!(class_at(&dial, dead_address).await, Some(Class::Refused));
    let none = dial.class_with(async { Ok(Vec::new()) }).await;
    assert_eq!(none, Some(Class::Dns));
}

#[rstest]
#[case::refused("Connection refused (os error 111)")]
#[case::dns("failed to lookup address information")]
#[case::auth("invalid username-password pair")]
fn a_server_reply_text_cannot_steer_the_class(#[case] text: &str) {
    assert_eq!(
        classify_check(&GlideError::Request(text.to_owned())),
        Class::Other
    );
}

/// The one Valkey connection `v` of a bootstrap, with these keys.
fn connection(keys: &str) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, {keys}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

async fn build_error(conn: &ValkeyConnection) -> ValkeyBuildError {
    ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None)
        .await
        .unwrap_err()
}

/// The GLIDE client checks the certificate against the address host and has no setting for another name, so a
/// `tls.serverName` is refused instead of being ignored.
#[tokio::test]
async fn a_tls_server_name_is_refused_while_the_client_cannot_take_it() {
    let conn = connection(
        "addresses: [\"127.0.0.1:6379\"], tls: {enable: true, serverName: cache.example.internal}",
    );
    let err = build_error(&conn).await;
    assert!(
        matches!(err, ValkeyBuildError::NotSupported(_, what) if what.starts_with("tls.serverName")),
        "{err}"
    );
}

/// A password file that holds nothing must never become a login without a password (semaphore refuses the start).
#[rstest]
#[case::nothing("")]
#[case::a_line_break("\n")]
#[case::white_space(" \t \n")]
#[tokio::test]
async fn an_empty_password_is_refused_at_the_start(#[case] content: &str) {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), content).unwrap();
    let conn = connection(&format!(
        "addresses: [\"127.0.0.1:1\"], password: {{fromFile: \"{}\"}}",
        file.path().display()
    ));
    assert_eq!(
        build_error(&conn).await.to_string(),
        "connection \"v\": password: secret cannot be resolved: the value is empty"
    );
}
