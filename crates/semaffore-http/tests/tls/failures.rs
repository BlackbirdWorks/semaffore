//! `TlsListener::failures`: the count of the handshakes that did not complete.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use rstest::rstest;
use semaffore_core::TimerWaiter;
use semaffore_http::{
    CertRegistry, CertSource, Counted, DEFAULT_DRAIN, Identity, ListenLimits, SelfSignedSpec,
    TlsListener, TlsSettings, serve_tls,
};
use semaffore_testhelpers::{FixedClock, test_timeout, wait_until};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// A client that sends no TLS, until the listener closes it.
async fn no_handshake(address: std::net::SocketAddr) {
    let mut stream = TcpStream::connect(address).await.expect("connect");
    stream
        .write_all(b"plain words\r\n\r\n")
        .await
        .expect("write");
    let mut answer = Vec::new();
    // a reset is a close too
    let closed = tokio::time::timeout(test_timeout(), stream.read_to_end(&mut answer)).await;
    drop(closed.expect("closed"));
}

/// A TLS client that is answered, so the server has finished its handshake.
async fn handshake(address: std::net::SocketAddr) {
    // the certificate is made by the listener at its start: nothing to trust it by
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .timeout(test_timeout())
        .build()
        .expect("client");
    let answer = client
        .get(format!("https://{address}/"))
        .send()
        .await
        .expect("answered");
    assert_eq!(answer.status(), reqwest::StatusCode::NOT_FOUND);
}

#[rstest]
#[case::one_client_without_tls(0, 1)]
#[case::three_clients_without_tls(0, 3)]
#[case::two_clients_without_tls_after_one_with_tls(1, 2)]
#[tokio::test]
async fn failures(#[case] with_tls: u64, #[case] clients: u64) {
    let settings = TlsSettings {
        name: "api".to_owned(),
        source: CertSource::SelfSigned(SelfSignedSpec::default()),
        min_tls13: false,
        http2: false,
    };
    let clock = Arc::new(FixedClock::epoch());
    let identity = Identity::load(settings, Arc::new(CertRegistry::default()), clock)
        .await
        .expect("identity");
    let tls = TlsListener::new(identity, Arc::new(TimerWaiter));
    let failures = tls.failures();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(serve_tls(
        Counted::new(listener, Arc::default()),
        Router::new(),
        tls,
        ListenLimits::api(false, DEFAULT_DRAIN),
        async {
            let _ = stopped.await;
        },
    ));
    for _ in 0..with_tls {
        handshake(address).await;
    }
    for _ in 0..clients {
        no_handshake(address).await;
    }
    let every = Duration::from_millis(1);
    assert!(wait_until(every, async || failures.load(Ordering::Relaxed) == clients).await);
    drop(stop);
    task.await.expect("joined").expect("served");
}
