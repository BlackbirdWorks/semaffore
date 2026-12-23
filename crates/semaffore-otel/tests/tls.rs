//! `https` collectors: an export reaches a TLS listener whose CA is trusted, an untrusted certificate is refused and
//! told once in the log (a class and a fixed cause, never the address), and a recovery is told too.

use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use semaffore_core::trace::{ServerStart, SpanEnd, Tracer};
use semaffore_otel::{OtelTracer, Settings};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use tracing_subscriber::fmt::MakeWriter;

#[cfg(test)]
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

#[cfg(test)]
impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
impl<'a> MakeWriter<'a> for Log {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[cfg(test)]
impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

#[cfg(test)]
struct Authority {
    key: rcgen::KeyPair,
    params: rcgen::CertificateParams,
    pem: String,
}

#[cfg(test)]
fn authority() -> Authority {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "semaffore test ca");
    let pem = params.self_signed(&key).unwrap().pem();
    Authority { key, params, pem }
}

/// A TLS listener signed by `authority`; each request line of an export is sent on the channel.
#[cfg(test)]
fn collector(authority: Authority) -> (SocketAddr, mpsc::Receiver<String>) {
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf = rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(
            &leaf_key,
            &rcgen::Issuer::new(authority.params, authority.key),
        )
        .unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(leaf.der().to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
            )
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(tcp) = stream else { return };
            let Ok(connection) =
                rustls::ServerConnection::new(Arc::<rustls::ServerConfig>::clone(&config))
            else {
                return;
            };
            let mut tls = rustls::StreamOwned::new(connection, tcp);
            let mut head = Vec::new();
            let mut byte = [0_u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                if !matches!(tls.read(&mut byte), Ok(1)) {
                    break;
                }
                head.extend_from_slice(&byte);
            }
            if head.is_empty() {
                continue;
            }
            let text = String::from_utf8_lossy(&head).into_owned();
            let length = text
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                })
                .unwrap_or(0);
            let mut body = vec![0_u8; length];
            let _ = tls.read_exact(&mut body);
            let _ =
                tls.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            let _ = tls.flush();
            let _ = sender.send(text.lines().next().unwrap_or("").to_owned());
        }
    });
    (address, receiver)
}

#[cfg(test)]
fn settings(endpoint: String, ca_pem: Option<Vec<u8>>) -> Settings {
    Settings {
        endpoint: Some(endpoint),
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem,
        variables: semaffore_otel::Variables::default(),
    }
}

#[cfg(test)]
fn one_span(tracer: &OtelTracer) {
    let mut span = tracer.server(&ServerStart {
        method: "POST",
        route: Some("/ofrep/v1/evaluate/flags"),
        path: "/ofrep/v1/evaluate/flags",
        host: "relay.local",
        peer: None,
        client: None,
        user_agent: None,
        http_version: "1.1",
        tls: false,
        traceparent: None,
        tracestate: None,
    });
    span.finish(SpanEnd {
        status: Some(200),
        failed: false,
        ..SpanEnd::default()
    });
}

#[test]
fn https_collector_export_trusted_and_untrusted() {
    let log = Log::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .finish(),
    )
    .unwrap();

    // untrusted: the certificate is signed by a CA the client does not know
    let (address, _requests) = collector(authority());
    let tracer = OtelTracer::otlp(&settings(
        format!("https://localhost:{}/base", address.port()),
        None,
    ))
    .unwrap();
    one_span(&tracer);
    one_span(&tracer);
    tracer.shutdown(Duration::from_secs(10)).unwrap();
    let text = log.text();
    assert_eq!(text.matches("export is failing").count(), 1, "{text}");
    assert!(
        text.contains("error=\"tls\"") || text.contains("error=tls"),
        "{text}"
    );
    assert!(!text.contains("localhost"), "{text}");
    assert!(!text.contains(&address.port().to_string()), "{text}");

    // trusted: the CA is given, the path is the base path plus the signal path, and the first delivery is told
    let ca = authority();
    let ca_pem = ca.pem.clone().into_bytes();
    let (address, requests) = collector(ca);
    let tracer = OtelTracer::otlp(&settings(
        format!("https://localhost:{}/base", address.port()),
        Some(ca_pem),
    ))
    .unwrap();
    one_span(&tracer);
    tracer.shutdown(Duration::from_secs(10)).unwrap();
    let line = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(line, "POST /base/v1/traces HTTP/1.1");
    assert!(
        log.text().contains("export delivered its first batch"),
        "{}",
        log.text()
    );

    // a base endpoint with a query: the signal path goes on the path and the query is not sent (the Go exporter builds
    // the URL of a base from its scheme, host and path; the query can carry a credential)
    let ca = authority();
    let ca_pem = ca.pem.clone().into_bytes();
    let (address, requests) = collector(ca);
    let tracer = OtelTracer::otlp(&settings(
        format!("https://localhost:{}/base/?k=v", address.port()),
        Some(ca_pem),
    ))
    .unwrap();
    one_span(&tracer);
    tracer.shutdown(Duration::from_secs(10)).unwrap();
    let line = requests.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(line, "POST /base/v1/traces HTTP/1.1");
}
