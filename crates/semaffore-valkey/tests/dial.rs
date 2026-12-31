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
use semaffore_core::{Class, TlsFault};
use semaffore_valkey::{Dial, GlideOptions, Roots, SystemRoots};
use semaffore_valkey::{ValkeyBuildError, ValkeyStore};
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
    serve(leaf.der().clone(), &leaf_key).await
}

/// A TLS server on a free port that shows `cert`.
async fn serve(
    cert: CertificateDer<'static>,
    cert_key: &rcgen::KeyPair,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let chain = vec![cert];
    let key = PrivateKeyDer::try_from(cert_key.serialize_der()).unwrap();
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
#[case::the_system_roots_alone_do_not_trust_the_private_server(
    true,
    false,
    true,
    Some(Class::Tls(TlsFault::UnknownIssuer))
)]
#[case::the_bundle_alone_does_not_trust_the_public_server(
    false,
    true,
    false,
    Some(Class::Tls(TlsFault::UnknownIssuer))
)]
#[tokio::test]
async fn class_with(
    #[case] system_roots: bool,
    #[case] bundled: bool,
    #[case] private_server: bool,
    #[case] want: Option<Class>,
) {
    let public = authority("a public style ca");
    let inner = authority("a private ca");
    let system = if system_roots {
        system_of(&public)
    } else {
        SystemRoots::from(Vec::new())
    };
    let bundle = bundled.then(|| inner.cert.pem().into_bytes());
    let (address, server) = tls_server(if private_server { inner } else { public }).await;
    let dial = dial_of(address, Some(Roots::new(system, bundle)));
    assert_eq!(class_at(&dial, address).await, want);
    server.abort();
}

/// The client gets the system roots and the bundle as one set.
#[rstest]
#[case::the_system_roots_then_the_bundle(true, true)]
#[case::the_system_roots_alone(true, false)]
#[case::the_bundle_alone(false, true)]
#[case::nothing(false, false)]
fn pems(#[case] system_roots: bool, #[case] bundled: bool) {
    let public = authority("a public style ca");
    let inner = authority("a private ca");
    let system = if system_roots {
        system_of(&public)
    } else {
        SystemRoots::from(Vec::new())
    };
    let roots = Roots::new(system, bundled.then(|| inner.cert.pem().into_bytes()));
    let parsed: Vec<CertificateDer<'static>> = roots
        .pems()
        .iter()
        .flat_map(|pem| CertificateDer::pem_slice_iter(pem).map(Result::unwrap))
        .collect();
    let want: Vec<CertificateDer<'static>> = [(system_roots, &public), (bundled, &inner)]
        .into_iter()
        .filter(|(given, _)| *given)
        .map(|(_, ca)| ca.cert.der().clone())
        .collect();
    assert_eq!(parsed, want);
}

/// The roots are taken as given: a bundle that is no certificate is handed on as it is.
#[rstest]
#[case::empty(b"")]
#[case::not_a_certificate(b"not a certificate")]
fn roots_new(#[case] bundle: &[u8]) {
    let roots = Roots::new(SystemRoots::from(Vec::new()), Some(bundle.to_vec()));
    assert_eq!(roots.pems(), [bundle.to_vec()]);
}

#[rstest]
#[case::no_address(&[], false)]
#[case::one(&["a"], true)]
#[case::several(&["a", "b"], true)]
fn of(#[case] hosts: &[&str], #[case] made: bool) {
    let addresses: Vec<(String, u16)> = hosts.iter().map(|host| ((*host).to_owned(), 1)).collect();
    assert_eq!(Dial::of(&addresses, None, BOUND).is_some(), made);
}

/// The dial looks the host up itself.
#[rstest]
#[case::a_listener_without_tls(true, None)]
#[case::nothing_listens(false, Some(Class::Refused))]
#[tokio::test]
async fn class(#[case] listens: bool, #[case] want: Option<Class>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let kept = listens.then_some(listener);
    let dial = Dial::of(&[("127.0.0.1".to_owned(), port)], None, BOUND).unwrap();
    assert_eq!(dial.class().await, want);
    drop(kept);
}

#[rstest]
#[tokio::test]
async fn class_with_dead_and_live_addresses() {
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
#[rstest]
#[tokio::test]
async fn connect_with_a_tls_server_name() {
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
async fn connect_with(#[case] content: &str) {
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

/// A server whose own self-signed certificate is the CA bundle (`openssl req -x509`, which sets the CA mark unless told
/// otherwise). Semaphore takes both; the TLS library here refuses the marked one, and the check says why.
#[rstest]
#[case::without_the_ca_mark_it_connects(false, "localhost", 2090, None)]
#[case::with_the_ca_mark_it_is_refused_as_a_ca(true, "localhost", 2090, Some(TlsFault::CaAsServer))]
#[case::another_name(false, "cache.invalid", 2090, Some(TlsFault::NameMismatch))]
#[case::an_expired_one(false, "localhost", 2001, Some(TlsFault::Expired))]
#[tokio::test]
async fn class_with_a_self_signed_bundle(
    #[case] ca_mark: bool,
    #[case] name: &str,
    #[case] last_year: i32,
    #[case] want: Option<TlsFault>,
) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
    if ca_mark {
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    }
    params.not_before = rcgen::date_time_ymd(2000, 1, 1);
    params.not_after = rcgen::date_time_ymd(last_year, 1, 1);
    let cert = params.self_signed(&key).unwrap();
    let (address, server) = serve(cert.der().clone(), &key).await;
    let roots = Roots::new(SystemRoots::from(Vec::new()), Some(cert.pem().into_bytes()));
    let dial = dial_of(address, Some(roots));
    assert_eq!(class_at(&dial, address).await, want.map(Class::Tls));
    server.abort();
}

/// What the operator reads for each fault: the reason, and what to do about it.
#[rstest]
#[case::unknown_issuer(
    TlsFault::UnknownIssuer,
    "the TLS handshake failed: unknown issuer: give the CA that signed the server certificate in tls.caBundleFile"
)]
#[case::name_mismatch(
    TlsFault::NameMismatch,
    "the TLS handshake failed: name mismatch: the server certificate does not name the host of the address"
)]
#[case::expired(
    TlsFault::Expired,
    "the TLS handshake failed: the server certificate is expired or not valid yet: renew it and check the clock of the relay"
)]
#[case::marked_as_a_ca(
    TlsFault::CaAsServer,
    "the TLS handshake failed: the server certificate is marked as a CA, which is refused for a server certificate, whether self-signed or signed by a CA: make it with basicConstraints=critical,CA:FALSE"
)]
#[case::any_other(
    TlsFault::Other,
    "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
)]
fn the_cause_of_a_tls_fault_names_it(#[case] fault: TlsFault, #[case] want: &str) {
    let class = Class::Tls(fault);
    assert_eq!(class.word(), "tls");
    assert_eq!(class.cause(), want);
}
