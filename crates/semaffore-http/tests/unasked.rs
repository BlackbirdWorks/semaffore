//! Connections that have not sent a request: how long an HTTP/2 one is held, and what a stop does with a cleartext one.
//!
//! The clock is paused, so the limits pass without a wait and the times seen are those of the relay's timers. Where a
//! time is measured from before the connection, the clock is also held until the client has sent what it sends.

#[cfg(test)]
mod rows {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::Router;
    use axum::routing::get;
    use jiff::Timestamp;
    use rustls::pki_types::{CertificateDer, ServerName};
    use semaffore_eval::Clock;
    use semaffore_http::{
        CertSource, Connections, Counted, Identity, ListenLimits, TlsListener, TlsSettings,
        serve_any,
    };
    use semaffore_testhelpers::{ManualWaiter, scaled, wait_until};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::time::Instant;

    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    /// An empty SETTINGS frame.
    const SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];
    const GOAWAY: u8 = 7;
    /// Far past every limit of the listener: the paused clock would reach it only if the listener held on.
    const NEVER: Duration = Duration::from_secs(3600);
    const SECOND: Duration = Duration::from_secs(1);
    /// The bound of a wait for the relay against a hang, on the real clock.
    const GUARD: Duration = Duration::from_secs(60);

    trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
    impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

    struct SystemClock;

    impl Clock for SystemClock {
        fn now(&self) -> Timestamp {
            Timestamp::now()
        }
    }

    struct Running {
        address: SocketAddr,
        /// The certificate to trust; `None` for a cleartext listener.
        trust: Option<CertificateDer<'static>>,
        connections: Arc<Connections>,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
        _files: tempfile::TempDir,
    }

    /// A listener with HTTP/2: by ALPN with `tls`, else by prior knowledge next to HTTP/1.1.
    async fn start(tls: bool) -> Running {
        let files = tempfile::tempdir().expect("tempdir");
        let (mut trust, mut listener_tls) = (None, None);
        if tls {
            let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
                .expect("certificate");
            let (cert_file, key_file) = (files.path().join("crt"), files.path().join("key"));
            std::fs::write(&cert_file, pair.cert.pem()).expect("cert");
            std::fs::write(&key_file, pair.signing_key.serialize_pem()).expect("key");
            trust = Some(pair.cert.der().clone());
            let settings = TlsSettings {
                name: "api".to_owned(),
                source: CertSource::Files {
                    cert_file,
                    key_file,
                },
                min_tls13: false,
                http2: true,
            };
            let identity = Identity::load(settings, Arc::default(), Arc::new(SystemClock))
                .await
                .expect("identity");
            listener_tls = Some(TlsListener::new(identity, Arc::new(ManualWaiter::new())));
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let connections: Arc<Connections> = Arc::default();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(serve_any(
            Counted::new(listener, Arc::clone(&connections)),
            Router::new().route("/ping", get(|| async { "pong" })),
            listener_tls,
            ListenLimits::api(!tls, NEVER),
            async {
                let _ = stopped.await;
            },
        ));
        Running {
            address,
            trust,
            connections,
            stop,
            task,
            _files: files,
        }
    }

    impl Running {
        async fn connect(&self) -> Box<dyn Io> {
            let tcp = TcpStream::connect(self.address).await.expect("connect");
            let Some(trust) = &self.trust else {
                return Box::new(tcp);
            };
            let mut roots = rustls::RootCertStore::empty();
            roots.add(trust.clone()).expect("root");
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.alpn_protocols = vec![b"h2".to_vec()];
            let name = ServerName::try_from("localhost").expect("name");
            let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
            Box::new(connector.connect(name, tcp).await.expect("handshake"))
        }
    }

    /// The type and the flags of the next HTTP/2 frame.
    async fn frame(client: &mut Box<dyn Io>) -> (u8, u8) {
        let mut head = [0_u8; 9];
        client.read_exact(&mut head).await.expect("a frame");
        let [a, b, c, kind, flags, ..] = head;
        let mut payload = vec![0; usize::try_from(u32::from_be_bytes([0, a, b, c])).expect("size")];
        client.read_exact(&mut payload).await.expect("its payload");
        (kind, flags)
    }

    /// Holds a paused clock where it is until the answer is dropped: tokio does not move it on by itself while a
    /// blocking task runs.
    fn hold_clock() -> std::sync::mpsc::Sender<()> {
        let (hold, waiting) = std::sync::mpsc::channel::<()>();
        drop(tokio::task::spawn_blocking(move || waiting.recv()));
        hold
    }

    /// Reads until the relay closes, however it closes. The guard against a hang is a thread and no timer of tokio: a
    /// paused clock moves on to the next timer whenever the runtime is idle, so also to that one, before the relay has
    /// armed its own or before its close has arrived.
    async fn closed(client: &mut Box<dyn Io>) {
        let (ended, running) = std::sync::mpsc::channel::<()>();
        let (late, overdue) = oneshot::channel::<()>();
        std::thread::spawn(move || {
            if running.recv_timeout(scaled(GUARD))
                == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            {
                let _ = late.send(());
            }
        });
        let mut rest = Vec::new();
        tokio::select! {
            // a reset, or an end of TLS without its notice, is a close too
            read = client.read_to_end(&mut rest) => drop(read),
            Ok(()) = overdue => panic!("the relay does not close the connection"),
        }
        drop(ended);
    }

    #[tokio::test]
    async fn a_connection_that_does_not_open_h2_is_closed_as_go_closes_it() {
        let half = PREFACE.get(..10).expect("a half");
        let header = semaffore_http::READ_HEADER_TIMEOUT;
        // `prefaceTimeout` and `firstSettingsTimeout` of the Go `http2` server
        let cases: [(&str, &[u8], Duration); 3] = [
            ("nothing sent", b"", header),
            ("half a preface", half, header),
            ("preface without SETTINGS", PREFACE, Duration::from_secs(2)),
        ];
        tokio::time::pause();
        for tls in [true, false] {
            for (name, sent, limit) in cases {
                // all the client does takes no time: what is seen as held is what a timer of the relay measured
                let clock = hold_clock();
                let relay = start(tls).await;
                let begun = Instant::now();
                let mut client = relay.connect().await;
                client.write_all(sent).await.expect("send");
                client.flush().await.expect("flush");
                drop(clock);
                closed(&mut client).await;
                let held = begun.elapsed();
                assert!(
                    held >= limit && held < limit + SECOND,
                    "{name}, tls {tls}: held {held:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_client_that_opens_h2_is_not_cut_at_the_header_limit() {
        for tls in [true, false] {
            let relay = start(tls).await;
            let io = relay.connect().await;
            let (mut client, connection) = h2::client::handshake(io).await.expect("h2");
            let driven = tokio::spawn(connection);
            // opened and not yet asked, past the header limit
            tokio::time::pause();
            tokio::time::sleep(semaffore_http::READ_HEADER_TIMEOUT + SECOND).await;
            tokio::time::resume();
            for round in 0..2 {
                let request = axum::http::Request::get("https://localhost/ping")
                    .body(())
                    .expect("request");
                client = client.ready().await.expect("ready");
                let (response, _) = client.send_request(request, true).expect("send");
                let response = response.await.expect("answer");
                assert_eq!(response.status(), 200, "round {round}, tls {tls}");
                tokio::time::pause();
                tokio::time::sleep(semaffore_http::READ_HEADER_TIMEOUT + SECOND).await;
                tokio::time::resume();
            }
            driven.abort();
        }
    }

    #[tokio::test]
    async fn a_stop_says_goaway_at_once_to_a_cleartext_h2_connection_with_no_request() {
        let relay = start(false).await;
        let mut client = relay.connect().await;
        client
            .write_all(&[PREFACE, SETTINGS].concat())
            .await
            .expect("send");
        // the acknowledgement: the relay has read the preface and the SETTINGS
        while frame(&mut client).await != (4, 1) {}
        tokio::time::pause();
        let begun = Instant::now();
        relay.stop.send(()).expect("stop");
        while frame(&mut client).await.0 != GOAWAY {}
        let waited = begun.elapsed();
        assert!(waited < SECOND, "GOAWAY after {waited:?}");
        drop(client);
        relay.task.await.expect("task").expect("served");
    }

    /// The bound of `net/http` `Shutdown` for a connection that has not asked: 5 seconds from its accept.
    #[tokio::test]
    async fn a_stop_closes_a_silent_cleartext_connection_at_five_seconds() {
        let relay = start(false).await;
        let begun = Instant::now();
        let mut client = relay.connect().await;
        let accepted = wait_until(Duration::from_millis(5), NEVER, async || {
            relay.connections.open() == 1
        })
        .await;
        assert!(accepted);
        tokio::time::pause();
        relay.stop.send(()).expect("stop");
        closed(&mut client).await;
        let held = begun.elapsed();
        let bound = Duration::from_secs(5);
        assert!(held >= bound && held < bound + SECOND, "held {held:?}");
        relay.task.await.expect("task").expect("served");
        tokio::time::resume();
    }
}
