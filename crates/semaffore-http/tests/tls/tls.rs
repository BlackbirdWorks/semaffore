//! TLS listeners: certificates generated at test time, HTTPS over HTTP/1.1 and HTTP/2 by ALPN, the answer to plain HTTP,
//! the handshake bound, reload of the files, `/info`, and the drain at shutdown. Go rows: `server_tls_test.go`,
//! `tlscert_test.go`, `selfsigned_test.go`.

#[cfg(test)]
mod rows {
    use std::net::SocketAddr;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::extract::ConnectInfo;
    use axum::routing::get;
    use jiff::Timestamp;
    use rstest::rstest;
    use rustls::crypto::aws_lc_rs::{self, cipher_suite, kx_group};
    use rustls::crypto::{CryptoProvider, SupportedKxGroup};
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName};
    use rustls::version::{TLS12, TLS13};
    use rustls::{
        CipherSuite, HandshakeKind, NamedGroup, SupportedCipherSuite, SupportedProtocolVersion,
    };
    use semaffore_eval::Clock;
    use semaffore_http::{
        CertRegistry, CertSource, Identity, PairFault, Redacted, SelfSignedSpec, TlsError,
        TlsSettings,
    };
    use semaffore_http::{
        Connections, Counted, CutWrite, DEFAULT_DRAIN, ListenLimits, Streamed, TlsListener,
        serve_any, serve_tls,
    };
    use semaffore_testhelpers::{ManualWaiter, test_timeout, wait_until, within_test_timeout};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{Notify, oneshot};

    /// The start of the PEM label of a key: an error text must not carry it.
    const MARKER: &str = "PRIVATE";

    struct Authority {
        key: rcgen::KeyPair,
        params: rcgen::CertificateParams,
        pem: String,
    }

    fn authority() -> Authority {
        let key = rcgen::KeyPair::generate().expect("key");
        let mut params = rcgen::CertificateParams::new(Vec::new()).expect("params");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "semaffore test ca");
        let pem = params.self_signed(&key).expect("ca").pem();
        Authority { key, params, pem }
    }

    /// A leaf for localhost signed by the authority: the PEM chain and the PEM key.
    fn leaf(authority: &Authority) -> (String, String) {
        let key = rcgen::KeyPair::generate().expect("key");
        let issuer = rcgen::Issuer::new(authority.params.clone(), &authority.key);
        let cert =
            rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                .expect("params")
                .signed_by(&key, &issuer)
                .expect("leaf");
        (cert.pem(), key.serialize_pem())
    }

    struct Files {
        dir: tempfile::TempDir,
    }

    impl Files {
        fn new(cert: &str, key: &str) -> Self {
            let files = Self {
                dir: tempfile::tempdir().expect("tempdir"),
            };
            files.write(cert, key);
            files
        }

        fn write(&self, cert: &str, key: &str) {
            std::fs::write(self.cert(), cert).expect("cert");
            std::fs::write(self.key(), key).expect("key");
        }

        fn cert(&self) -> std::path::PathBuf {
            self.dir.path().join("tls.crt")
        }

        fn key(&self) -> std::path::PathBuf {
            self.dir.path().join("tls.key")
        }

        fn source(&self) -> CertSource {
            CertSource::Files {
                cert_file: self.cert(),
                key_file: self.key(),
            }
        }
    }

    /// An authority, a leaf of it and the files that hold the leaf.
    struct Pki {
        authority: Authority,
        files: Files,
    }

    fn pki() -> Pki {
        let authority = authority();
        let (cert, key) = leaf(&authority);
        let files = Files::new(&cert, &key);
        Pki { authority, files }
    }

    fn url(address: SocketAddr, path: &str) -> String {
        format!("https://localhost:{}{path}", address.port())
    }

    struct FixedAt(AtomicI64);

    impl Clock for FixedAt {
        fn now(&self) -> Timestamp {
            Timestamp::from_second(self.0.load(Ordering::SeqCst)).expect("time")
        }
    }

    fn clock() -> Arc<FixedAt> {
        Arc::new(FixedAt(AtomicI64::new(Timestamp::now().as_second())))
    }

    fn settings(source: CertSource, http2: bool, min_tls13: bool) -> TlsSettings {
        TlsSettings {
            name: "api".to_owned(),
            source,
            min_tls13,
            http2,
        }
    }

    struct Running {
        address: SocketAddr,
        registry: Arc<CertRegistry>,
        waiter: Arc<ManualWaiter>,
        failures: Arc<AtomicU64>,
        stop: Option<oneshot::Sender<()>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Running {
        async fn stop(mut self) {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }
            within_test_timeout("the listener ends", self.task)
                .await
                .unwrap()
                .expect("task");
        }
    }

    /// A handler that says when it is entered and waits to be released.
    struct Gate {
        entered: Notify,
        release: Notify,
    }

    fn routes(gate: Option<Arc<Gate>>) -> Router {
        Router::new()
            .route("/ping", get(|| async { "pong" }))
            .route(
                "/slow",
                get(move || {
                    let gate = gate.clone();
                    async move {
                        if let Some(gate) = gate {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        "slow"
                    }
                }),
            )
    }

    async fn start(
        settings: TlsSettings,
        handshake: Duration,
        clock: Arc<FixedAt>,
        gate: Option<Arc<Gate>>,
    ) -> Running {
        start_bounded(settings, (handshake, 1024), clock, gate).await
    }

    /// [`start`] with a bound on the handshakes in progress: their time and their number.
    async fn start_bounded(
        settings: TlsSettings,
        (handshake, pending): (Duration, usize),
        clock: Arc<FixedAt>,
        gate: Option<Arc<Gate>>,
    ) -> Running {
        let connections = Arc::default();
        start_counted(settings, (handshake, pending), clock, gate, connections).await
    }

    /// [`start_bounded`] with the connections of the listener, and their limit.
    async fn start_counted(
        settings: TlsSettings,
        (handshake, pending): (Duration, usize),
        clock: Arc<FixedAt>,
        gate: Option<Arc<Gate>>,
        connections: Arc<Connections>,
    ) -> Running {
        let registry = Arc::new(CertRegistry::default());
        let identity = Identity::load(settings, Arc::clone(&registry), clock)
            .await
            .expect("identity");
        let waiter = Arc::new(ManualWaiter::new());
        let tls = TlsListener::new(identity, Arc::<ManualWaiter>::clone(&waiter))
            .with_handshake_timeout(handshake)
            .with_max_pending_handshakes(NonZeroUsize::new(pending).expect("a count"));
        let failures = tls.failures();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = serve_tls(
                Counted::new(listener, connections),
                routes(gate),
                tls,
                ListenLimits::api(false, DEFAULT_DRAIN),
                async {
                    let _ = stopped.await;
                },
            )
            .await;
        });
        Running {
            address,
            registry,
            waiter,
            failures,
            stop: Some(stop),
            task,
        }
    }

    /// [`start`] of a listener on `source`, with nothing held back.
    async fn started(source: CertSource, http2: bool) -> Running {
        start(
            settings(source, http2, false),
            test_timeout(),
            clock(),
            None,
        )
        .await
    }

    fn client(ca_pem: &str, address: SocketAddr, h1_only: bool) -> reqwest::Client {
        let mut builder = trusting(ca_pem, address);
        if h1_only {
            builder = builder.http1_only();
        }
        builder.build().expect("client")
    }

    /// A client of `localhost` at `address` that trusts `ca_pem`.
    fn trusting(ca_pem: &str, address: SocketAddr) -> reqwest::ClientBuilder {
        reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(ca_pem.as_bytes()).expect("ca"))
            .resolve("localhost", address)
    }

    fn connector(ca_pem: &str) -> tokio_rustls::TlsConnector {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots.add(cert.expect("ca")).expect("root");
        }
        let config =
            rustls::ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
        tokio_rustls::TlsConnector::from(Arc::new(config))
    }

    async fn peer_certificate(address: SocketAddr, ca_pem: &str) -> Vec<u8> {
        let connector = connector(ca_pem);
        let tcp = TcpStream::connect(address).await.expect("connect");
        let tls = connector
            .connect(ServerName::try_from("localhost").expect("name"), tcp)
            .await
            .expect("handshake");
        tls.get_ref()
            .1
            .peer_certificates()
            .and_then(|chain| chain.first())
            .map(|der| der.as_ref().to_vec())
            .expect("peer certificate")
    }

    fn der_of(pem: &str) -> Vec<u8> {
        CertificateDer::from_pem_slice(pem.as_bytes())
            .expect("pem")
            .as_ref()
            .to_vec()
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        within_test_timeout(what, async {
            while !done() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    /// What the client offers.
    enum Offer {
        Default,
        Http1Only,
        MaxTls12,
    }

    /// The socket under TLS is shared on a listener that serves streams: a stream goes through it part by part.
    #[rstest]
    #[case::http_1(true)]
    #[case::http_2(false)]
    #[tokio::test]
    async fn a_stream_goes_over_tls_on_a_listener_that_serves_streams(#[case] h1_only: bool) {
        let pki = pki();
        let (events, received) = tokio::sync::mpsc::channel::<&'static str>(1);
        let received = Arc::new(std::sync::Mutex::new(Some(received)));
        let route = get(move || async move {
            let events = received.lock().expect("lock").take().expect("one request");
            let parts = futures_util::stream::unfold(events, |mut events| async move {
                let event = events.recv().await?;
                Some((Ok::<_, std::convert::Infallible>(event), events))
            });
            let mut answer = axum::response::Response::new(axum::body::Body::from_stream(parts));
            answer.extensions_mut().insert(Streamed);
            answer
        });
        let registry = Arc::new(CertRegistry::default());
        let identity = Identity::load(settings(pki.files.source(), true, false), registry, clock())
            .await
            .expect("identity");
        let tls = TlsListener::new(identity, Arc::new(ManualWaiter::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let limits = ListenLimits::api(false, DEFAULT_DRAIN).with_streams();
        let routes = Router::new().route("/events", route);
        let task = tokio::spawn(serve_tls(listener, routes, tls, limits, async {
            let _ = stopped.await;
        }));
        let asked = client(&pki.authority.pem, address, h1_only).get(url(address, "/events"));
        let mut answer = asked.send().await.expect("answered");
        for event in ["one", "two"] {
            events.send(event).await.expect("open");
            let mut part = Vec::new();
            // over HTTP/2 the last byte of a part is a frame of its own
            while part.len() < event.len() {
                part.extend_from_slice(&answer.chunk().await.expect("read").expect("open"));
            }
            assert_eq!(part, event.as_bytes());
        }
        drop(events);
        while let Some(rest) = answer.chunk().await.expect("read") {
            assert_eq!(rest, "");
        }
        drop(answer);
        stop.send(()).expect("runs");
        task.await.expect("task").expect("serves");
    }

    #[rstest]
    #[case::h2_listener_h2_client(true, false, Offer::Default, Some(reqwest::Version::HTTP_2))]
    #[case::h2_listener_http_1_client(
        true,
        false,
        Offer::Http1Only,
        Some(reqwest::Version::HTTP_11)
    )]
    #[case::listener_without_h2_client_offers_h2(
        false,
        false,
        Offer::Default,
        Some(reqwest::Version::HTTP_11)
    )]
    #[case::minimum_version_1_3_refuses_a_tls_1_2_client(true, true, Offer::MaxTls12, None)]
    #[case::default_minimum_accepts_a_tls_1_2_client(
        true,
        false,
        Offer::MaxTls12,
        Some(reqwest::Version::HTTP_2)
    )]
    #[tokio::test]
    async fn https_answers_over_the_protocol_that_alpn_picks(
        #[case] http2: bool,
        #[case] min_tls13: bool,
        #[case] offer: Offer,
        #[case] want: Option<reqwest::Version>,
    ) {
        let pki = pki();
        let settings = settings(pki.files.source(), http2, min_tls13);
        let running = start(settings, test_timeout(), clock(), None).await;
        let (ca, address) = (&pki.authority.pem, running.address);
        let client = match offer {
            Offer::MaxTls12 => trusting(ca, address)
                .max_tls_version(reqwest::tls::Version::TLS_1_2)
                .build()
                .expect("client"),
            Offer::Http1Only => client(ca, address, true),
            Offer::Default => client(ca, address, false),
        };
        match (client.get(url(address, "/ping")).send().await, want) {
            (Ok(response), Some(version)) => {
                let got = (response.version(), response.status().as_u16());
                assert_eq!(got, (version, 200));
                assert_eq!(response.text().await.expect("body"), "pong");
            }
            (Err(error), None) if error.is_connect() => {}
            (got, want) => panic!("{got:?}, want {want:?}"),
        }
        running.stop().await;
    }

    /// The peer port of the connection.
    async fn socket(ConnectInfo(peer): ConnectInfo<SocketAddr>) -> String {
        peer.port().to_string()
    }

    #[rstest]
    #[case::tls_http_1(true, false)]
    #[case::tls_http_2(true, true)]
    #[case::cleartext_http_1(false, false)]
    #[case::cleartext_http_2(false, true)]
    #[tokio::test]
    async fn every_accepted_socket_sends_without_delay(#[case] tls: bool, #[case] h2: bool) {
        let pki = pki();
        let identity = Identity::load(
            settings(pki.files.source(), true, false),
            Arc::new(CertRegistry::default()),
            clock(),
        )
        .await
        .expect("identity");
        let listens_tls = tls.then(|| TlsListener::new(identity, Arc::new(ManualWaiter::new())));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let connections = Arc::new(Connections::default());
        let task = tokio::spawn(serve_any(
            Counted::new(listener, Arc::clone(&connections)),
            Router::new().route("/socket", get(socket)),
            listens_tls,
            ListenLimits::api(true, DEFAULT_DRAIN),
            async {
                let _ = stopped.await;
            },
        ));
        let builder = trusting(&pki.authority.pem, address);
        let client = match (tls, h2) {
            (_, false) => builder.http1_only(),
            (true, true) => builder,
            (false, true) => builder.http2_prior_knowledge(),
        }
        .build()
        .expect("client");
        let scheme = if tls { "https" } else { "http" };
        let url = format!("{scheme}://localhost:{}/socket", address.port());
        let mut answers = Vec::new();
        for _ in 0..3 {
            let response = client.get(&url).send().await.expect("answer");
            assert_eq!(response.version() == reqwest::Version::HTTP_2, h2);
            answers.push(response.text().await.expect("body"));
        }
        let first = answers.first().cloned().unwrap_or_default();
        assert_eq!(connections.accepted_without_delay(), 1);
        assert_eq!(answers, vec![first; 3], "one connection");
        drop(client);
        let _ = stop.send(());
        within_test_timeout("the listener ends", task)
            .await
            .unwrap()
            .expect("task")
            .expect("served");
    }

    #[rstest]
    #[tokio::test]
    async fn plain_http_on_a_tls_listener_gets_the_answer_of_net_http() {
        let Pki { files, .. } = pki();
        let running = started(files.source(), false).await;
        let mut stream = TcpStream::connect(running.address).await.expect("connect");
        stream
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("write");
        let mut answer = Vec::new();
        within_test_timeout("closed", stream.read_to_end(&mut answer))
            .await
            .unwrap()
            .expect("read");
        assert_eq!(
            String::from_utf8_lossy(&answer),
            "HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n"
        );
        until("the failure is counted", || {
            running.failures.load(Ordering::Relaxed) == 1
        })
        .await;
        running.stop().await;
    }

    #[rstest]
    #[tokio::test]
    async fn a_client_that_never_finishes_the_handshake_is_cut_and_counted() {
        let Pki {
            authority, files, ..
        } = pki();
        let running = start(
            settings(files.source(), true, false),
            Duration::from_secs(1),
            clock(),
            None,
        )
        .await;
        // the limit falls on a clock that only this row moves, so it cuts no handshake of a slow machine
        let held = hold_clock();
        let mut stalled = TcpStream::connect(running.address).await.expect("connect");
        within_test_timeout("the silent client is cut", async {
            while running.failures.load(Ordering::Relaxed) == 0 {
                tokio::time::advance(Duration::from_secs(1)).await;
            }
        })
        .await
        .unwrap();
        let mut rest = Vec::new();
        let read = within_test_timeout(
            "the server closes the connection",
            stalled.read_to_end(&mut rest),
        )
        .await
        .unwrap();
        assert!(matches!(read, Ok(0)), "{read:?}");
        assert_eq!(running.failures.load(Ordering::Relaxed), 1);
        // the accept loop is still up
        let client = client(&authority.pem, running.address, false);
        let answer = client
            .get(url(running.address, "/ping"))
            .send()
            .await
            .expect("answer");
        assert_eq!(answer.status(), 200);
        drop(held);
        running.stop().await;
    }

    /// Stops the paused clock from moving on its own: only `tokio::time::advance` moves it until the value is dropped.
    /// Should a row hang, the clock is let go after [`test_timeout`], so its timeouts fire and it fails.
    fn hold_clock() -> std::sync::mpsc::Sender<()> {
        tokio::time::pause();
        let (held, released) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || {
            let _ = released.recv_timeout(test_timeout());
        });
        held
    }

    /// The handshake on a connection that is already open, one request, and the whole answer.
    async fn ping(
        stream: TcpStream,
        connector: tokio_rustls::TlsConnector,
    ) -> std::io::Result<String> {
        let name = ServerName::try_from("localhost").expect("name");
        let mut tls = connector.connect(name, stream).await?;
        tls.write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut answer = String::new();
        tls.read_to_string(&mut answer).await?;
        Ok(answer)
    }

    // the clock does not move, so no handshake gets older than the grace age however slow the machine is
    #[rstest]
    #[tokio::test]
    async fn a_full_set_of_young_handshakes_closes_none_for_the_clients_that_wait() {
        let Pki {
            authority, files, ..
        } = pki();
        let running = start_bounded(
            settings(files.source(), false, false),
            (test_timeout(), 2),
            clock(),
            None,
        )
        .await;
        let held = hold_clock();
        // all are connected before the first of them says anything: the set is full and three wait
        let mut streams = Vec::new();
        for _ in 0..5 {
            streams.push(TcpStream::connect(running.address).await.expect("connect"));
        }
        let mut clients = tokio::task::JoinSet::new();
        for stream in streams {
            clients.spawn(ping(stream, connector(&authority.pem)));
        }
        while let Some(answer) = clients.join_next().await {
            let answer = answer.expect("task").expect("not closed");
            assert!(answer.ends_with("pong"), "{answer}");
        }
        assert_eq!(running.failures.load(Ordering::Relaxed), 0);
        drop(held);
        running.stop().await;
    }

    // the connection limit is reached before the bound on handshakes: the client is never accepted to ask for a place
    #[rstest]
    #[tokio::test]
    async fn a_listener_at_its_connection_limit_closes_its_oldest_silent_handshake() {
        let Pki {
            authority, files, ..
        } = pki();
        let connections = Arc::new(Connections::new(NonZeroUsize::new(2)));
        let running = start_counted(
            settings(files.source(), true, false),
            (Duration::from_hours(24), 1024),
            clock(),
            None,
            Arc::clone(&connections),
        )
        .await;
        let held = hold_clock();
        let mut oldest = TcpStream::connect(running.address).await.expect("connect");
        let mut newer = TcpStream::connect(running.address).await.expect("connect");
        until("both are accepted", || connections.open() == 2).await;
        let client = client(&authority.pem, running.address, false);
        let request = tokio::spawn(client.get(url(running.address, "/ping")).send());
        // far less than the handshake timeout: only the limit ends the silent ones
        for _ in 0..60 {
            if running.failures.load(Ordering::Relaxed) > 0 {
                break;
            }
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        // the client takes the place of the oldest; the listener is full again, so the other silent one goes too
        for silent in [&mut oldest, &mut newer] {
            let mut rest = Vec::new();
            let read = within_test_timeout("the server closes it", silent.read_to_end(&mut rest))
                .await
                .unwrap();
            assert!(matches!(read, Ok(0)), "{read:?}");
        }
        let answer = request.await.expect("task").expect("answer");
        assert_eq!(answer.status(), 200);
        assert_eq!(running.failures.load(Ordering::Relaxed), 2);
        drop(held);
        running.stop().await;
    }

    // the listener takes connections in the order they were made, so both silent ones hold a slot before the client
    #[rstest]
    #[tokio::test]
    async fn a_full_set_of_old_silent_handshakes_loses_its_oldest_to_a_new_client() {
        let Pki {
            authority, files, ..
        } = pki();
        let running = start_bounded(
            settings(files.source(), true, false),
            (Duration::from_hours(24), 2),
            clock(),
            None,
        )
        .await;
        let held = hold_clock();
        let mut oldest = TcpStream::connect(running.address).await.expect("connect");
        let newer = TcpStream::connect(running.address).await.expect("connect");
        let client = client(&authority.pem, running.address, false);
        let request = tokio::spawn(client.get(url(running.address, "/ping")).send());
        // time passes until one is old enough to give way; nothing else is moved by it
        let answered = async {
            while running.failures.load(Ordering::Relaxed) == 0 {
                tokio::time::advance(Duration::from_secs(1)).await;
                tokio::task::yield_now().await;
            }
            request.await
        };
        // the guard is a thread, so it ends the wait while the clock is held
        let answer = within_test_timeout("a silent handshake gives way to the client", answered)
            .await
            .unwrap()
            .expect("task")
            .expect("answer");
        assert_eq!(answer.status(), 200);
        let mut rest = Vec::new();
        let read = oldest.read_to_end(&mut rest).await;
        assert!(matches!(read, Ok(0)), "{read:?}");
        assert_eq!(running.failures.load(Ordering::Relaxed), 1);
        let kept = newer.try_read(&mut [0_u8; 1]).map_err(|error| error.kind());
        assert_eq!(kept, Err(std::io::ErrorKind::WouldBlock));
        drop(held);
        running.stop().await;
    }

    const NOT_PEM: &str = "not pem";

    /// What a file of the pair holds: nothing, other text, the own half of the pair or the key of another certificate.
    #[derive(Clone, Copy)]
    enum Held {
        Missing,
        NotPem,
        Own,
        OfAnother,
    }

    #[rstest]
    #[case::no_certificate_file(Held::Missing, Held::Own, |e: &TlsError| matches!(e, TlsError::Read { what: "certificate", .. }))]
    #[case::no_key_file(Held::Own, Held::Missing, |e: &TlsError| matches!(e, TlsError::Read { what: "key", .. }))]
    #[case::certificate_file_without_pem(Held::NotPem, Held::Own, |e: &TlsError| matches!(e, TlsError::Pair { fault: PairFault::NoCertificate, .. }))]
    #[case::key_file_without_pem(Held::Own, Held::NotPem, |e: &TlsError| matches!(e, TlsError::Pair { fault: PairFault::NoKey, .. }))]
    #[case::key_of_another_certificate(Held::Own, Held::OfAnother, |e: &TlsError| matches!(e, TlsError::Pair { fault: PairFault::Mismatch, .. }))]
    #[tokio::test]
    async fn files_that_do_not_load_fail_the_start_with_their_class(
        #[case] cert: Held,
        #[case] key: Held,
        #[case] want: fn(&TlsError) -> bool,
    ) {
        let authority = authority();
        let own = leaf(&authority);
        let other = leaf(&authority);
        let dir = tempfile::tempdir().expect("dir");
        let cert_file = dir.path().join("c.pem");
        let key_file = dir.path().join("k.pem");
        for (file, held, text) in [(&cert_file, cert, &own.0), (&key_file, key, &own.1)] {
            let text = match held {
                Held::Missing => continue,
                Held::NotPem => NOT_PEM,
                Held::Own => text,
                Held::OfAnother => &other.1,
            };
            std::fs::write(file, text).expect("file");
        }
        let source = CertSource::Files {
            cert_file,
            key_file,
        };
        let registry = Arc::new(CertRegistry::default());
        let loaded = Identity::load(settings(source, false, false), registry, clock()).await;
        let error = loaded.expect_err("no identity");
        assert!(want(&error), "{error}");
        assert!(!error.to_string().contains(MARKER), "{error}");
    }

    #[rstest]
    #[tokio::test]
    async fn a_pair_given_as_secrets_is_served_and_reported_as_env() {
        let authority = authority();
        let (cert, key) = leaf(&authority);
        let running = start(
            settings(
                CertSource::Pem {
                    cert: cert.clone().into_bytes(),
                    key: Redacted::new(key.into_bytes()),
                },
                true,
                false,
            ),
            test_timeout(),
            clock(),
            None,
        )
        .await;
        let listeners = running.registry.snapshot();
        assert_eq!(listeners.len(), 1);
        let json = serde_json::to_value(&listeners).expect("json");
        assert_eq!(json[0]["source"], "env");
        assert_eq!(json[0]["name"], "api");
        assert!(json[0].get("certificate").is_none(), "{json}");
        assert_eq!(
            json[0]["names"],
            serde_json::json!(["localhost", "127.0.0.1"])
        );
        assert_eq!(
            peer_certificate(running.address, &authority.pem).await,
            der_of(&cert)
        );
        running.stop().await;
    }

    #[rstest]
    #[tokio::test]
    async fn a_changed_pair_is_served_by_the_next_handshakes_and_a_broken_one_keeps_the_last_good_one()
     {
        let authority = authority();
        let (cert_a, key_a) = leaf(&authority);
        let (cert_b, key_b) = leaf(&authority);
        let files = Files::new(&cert_a, &key_a);
        let running = start(
            settings(files.source(), true, false),
            test_timeout(),
            clock(),
            None,
        )
        .await;
        let fingerprint = |running: &Running| running.registry.snapshot()[0].fingerprint.clone();
        let first = fingerprint(&running);
        assert_eq!(
            peer_certificate(running.address, &authority.pem).await,
            der_of(&cert_a)
        );
        until("the loop waits", || running.waiter.waits() == 1).await;
        assert_eq!(running.waiter.delays(), vec![Duration::from_secs(30)]);

        // a pair that is replaced
        files.write(&cert_b, &key_b);
        running.waiter.tick();
        until("the pair is reloaded", || fingerprint(&running) != first).await;
        let second = fingerprint(&running);
        assert_eq!(
            peer_certificate(running.address, &authority.pem).await,
            der_of(&cert_b)
        );

        // a pair that does not load: the last good one stays, once for the same content
        for broken in [
            ("not pem", key_b.as_str()),
            (cert_a.as_str(), key_b.as_str()),
        ] {
            files.write(broken.0, broken.1);
            let waits = running.waiter.waits();
            running.waiter.tick();
            until("the look ends", || running.waiter.waits() > waits).await;
            assert_eq!(fingerprint(&running), second);
            assert_eq!(
                peer_certificate(running.address, &authority.pem).await,
                der_of(&cert_b)
            );
        }

        // the same files again: nothing to do; then a good pair comes back
        files.write(&cert_a, &key_a);
        running.waiter.tick();
        until("the first pair is back", || fingerprint(&running) == first).await;
        running.stop().await;
    }

    #[rstest]
    #[tokio::test]
    async fn an_open_connection_keeps_its_certificate_and_its_requests_across_a_reload() {
        let authority = authority();
        let (cert_a, key_a) = leaf(&authority);
        let (cert_b, key_b) = leaf(&authority);
        let files = Files::new(&cert_a, &key_a);
        let running = start(
            settings(files.source(), false, false),
            test_timeout(),
            clock(),
            None,
        )
        .await;
        let tcp = TcpStream::connect(running.address).await.expect("connect");
        let mut open = connector(&authority.pem)
            .connect(ServerName::try_from("localhost").expect("name"), tcp)
            .await
            .expect("handshake");

        let first = running.registry.snapshot()[0].fingerprint.clone();
        until("the loop waits", || running.waiter.waits() == 1).await;
        files.write(&cert_b, &key_b);
        running.waiter.tick();
        until("the pair is reloaded", || {
            running.registry.snapshot()[0].fingerprint != first
        })
        .await;
        assert_eq!(
            peer_certificate(running.address, &authority.pem).await,
            der_of(&cert_b),
            "a new connection gets the new pair"
        );

        open.write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let mut answer = Vec::new();
        let _ = open.read_to_end(&mut answer).await;
        assert!(
            answer.starts_with(b"HTTP/1.1 200"),
            "the open connection is served"
        );
        assert_eq!(
            open.get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .map(|der| der.as_ref().to_vec()),
            Some(der_of(&cert_a)),
            "the open connection keeps the pair it started with"
        );
        running.stop().await;
    }

    #[rstest]
    #[tokio::test]
    async fn a_generated_certificate_is_described_pinned_and_renewed_before_it_ends() {
        let clock = clock();
        let running = start(
            settings(
                CertSource::SelfSigned(SelfSignedSpec {
                    bind_host: "127.0.0.1".to_owned(),
                    hosts: vec!["relay.example.com".to_owned(), "10.1.2.3".to_owned()],
                    hostname: Some("machine.internal".to_owned()),
                }),
                true,
                false,
            ),
            Duration::from_secs(10),
            Arc::clone(&clock),
            None,
        )
        .await;
        let info = running.registry.snapshot().remove(0);
        assert_eq!(info.source, semaffore_http::CertOrigin::SelfSigned);
        assert_eq!(
            info.names,
            Some(
                [
                    "localhost",
                    "machine.internal",
                    "relay.example.com",
                    "127.0.0.1",
                    "::1",
                    "10.1.2.3"
                ]
                .map(str::to_owned)
                .to_vec()
            )
        );
        // five minutes before the start, one year after it, UTC
        let base = clock.0.load(Ordering::SeqCst);
        let at = |seconds: i64| Timestamp::from_second(seconds).expect("time").to_string();
        assert_eq!(info.not_before, at(base.saturating_sub(300)));
        assert_eq!(info.not_after, at(base.saturating_add(365 * 24 * 3600)));
        assert_eq!(info.fingerprint.len(), 64);
        assert!(
            info.certificate
                .starts_with("-----BEGIN CERTIFICATE-----\n")
        );
        assert!(info.certificate.ends_with("\n-----END CERTIFICATE-----\n"));
        // a client that pins the certificate of /info reaches the listener
        let pinned = client(&info.certificate, running.address, false);
        let answer = pinned
            .get(url(running.address, "/ping"))
            .send()
            .await
            .expect("answer");
        assert_eq!(answer.status(), 200);

        // 30 days before the end the loop replaces it
        clock
            .0
            .store(base.saturating_add(336 * 24 * 3600), Ordering::SeqCst);
        until("the loop waits", || running.waiter.waits() == 1).await;
        running.waiter.tick();
        until("the certificate is renewed", || {
            running.registry.snapshot()[0].fingerprint != info.fingerprint
        })
        .await;
        assert_eq!(
            running.registry.snapshot()[0].not_before,
            at(base.saturating_add(336 * 24 * 3600).saturating_sub(300))
        );
        running.stop().await;
    }

    #[rstest]
    #[tokio::test]
    async fn shutdown_lets_a_request_in_flight_finish_over_tls() {
        let Pki {
            authority, files, ..
        } = pki();
        let gate = Arc::new(Gate {
            entered: Notify::new(),
            release: Notify::new(),
        });
        let running = start(
            settings(files.source(), true, false),
            test_timeout(),
            clock(),
            Some(Arc::clone(&gate)),
        )
        .await;
        let client = client(&authority.pem, running.address, false);
        let slow = url(running.address, "/slow");
        let request = tokio::spawn(async move { client.get(slow).send().await?.text().await });
        within_test_timeout("the handler is entered", gate.entered.notified())
            .await
            .unwrap();
        let Running {
            stop,
            task,
            address,
            ..
        } = running;
        let _ = stop.expect("stop").send(());
        // a refused connect tells that the listener has seen the stop: it closes its socket and, in the same step, goes
        // on to wait for the open request, or ends
        let refused = wait_until(Duration::from_millis(5), async || {
            TcpStream::connect(address)
                .await
                .is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionRefused)
        })
        .await;
        assert!(refused, "the listener takes connections after the stop");
        assert!(!request.is_finished(), "the open request was cut");
        assert!(
            !task.is_finished(),
            "the listener ended with a request open"
        );
        gate.release.notify_one();
        let body = within_test_timeout("the request ends", request)
            .await
            .unwrap()
            .expect("task")
            .expect("answer");
        assert_eq!(body, "slow");
        within_test_timeout("the listener ends", task)
            .await
            .unwrap()
            .expect("task");
    }

    #[derive(Clone, Copy)]
    enum Client {
        /// Sends nothing.
        Silent,
        /// Finishes its handshake and sends nothing.
        SilentAfterHandshake,
        /// Makes its handshake and asks once the stop has begun.
        Late,
    }

    /// A stop does not wait out its bound for a connection that has sent no request: semaphore's `net/http` closes one
    /// that is 5 seconds old (`closeIdleConns`, Go issue 22682), and lets a younger one finish its handshake and ask.
    #[rstest]
    #[case::silent(Client::Silent)]
    #[case::silent_after_the_handshake(Client::SilentAfterHandshake)]
    #[case::late(Client::Late)]
    #[tokio::test]
    async fn shutdown_and_a_connection_that_has_not_asked_yet(#[case] row: Client) {
        let pki = pki();
        let identity = Identity::load(
            settings(pki.files.source(), false, false),
            Arc::default(),
            clock(),
        )
        .await
        .expect("identity");
        // neither the handshake bound nor the drain bound ends within the test
        let never = Duration::from_secs(3600);
        let tls =
            TlsListener::new(identity, Arc::new(ManualWaiter::new())).with_handshake_timeout(never);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let connections: Arc<Connections> = Arc::default();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(serve_tls(
            Counted::new(listener, Arc::clone(&connections)),
            routes(None),
            tls,
            ListenLimits::api(false, never),
            async {
                let _ = stopped.await;
            },
        ));
        let tcp = TcpStream::connect(address).await.expect("connect");
        let accepted = wait_until(Duration::from_millis(5), async || connections.open() == 1).await;
        assert!(accepted);
        let connector = connector(&pki.authority.pem);
        let name = ServerName::try_from("localhost").expect("name");
        let held = match row {
            Client::Silent => Some(tcp),
            Client::SilentAfterHandshake => {
                let mut client = connector.connect(name, tcp).await.expect("handshake");
                stop.send(()).expect("stop");
                let ended = within_test_timeout("the listener ends", task)
                    .await
                    .unwrap();
                ended.expect("task").expect("served");
                let mut rest = Vec::new();
                let _ = client.read_to_end(&mut rest).await;
                return;
            }
            Client::Late => {
                stop.send(()).expect("stop");
                // a refused connect tells that the listener has seen the stop
                let refused = wait_until(Duration::from_millis(5), async || {
                    TcpStream::connect(address).await.is_err()
                })
                .await;
                assert!(refused);
                let mut client = connector.connect(name, tcp).await.expect("handshake");
                client
                    .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .expect("request");
                let mut answer = Vec::new();
                within_test_timeout("the connection ends", client.read_to_end(&mut answer))
                    .await
                    .unwrap()
                    .expect("answer");
                let answer = String::from_utf8_lossy(&answer);
                assert!(answer.ends_with("pong"), "{answer}");
                let ended = within_test_timeout("the listener ends", task)
                    .await
                    .unwrap();
                ended.expect("task").expect("served");
                return;
            }
        };
        stop.send(()).expect("stop");
        let ended = within_test_timeout("the listener ends", task)
            .await
            .unwrap();
        ended.expect("task").expect("served");
        drop(held);
    }

    #[rstest]
    #[tokio::test]
    async fn the_registry_of_a_listener_is_what_info_says() {
        let Pki { files, .. } = pki();
        let running = started(files.source(), false).await;
        let json = serde_json::to_value(running.registry.snapshot()).expect("json");
        let entry = &json[0];
        let mut keys: Vec<&str> = entry
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "fingerprintSha256",
                "name",
                "names",
                "notAfter",
                "notBefore",
                "source"
            ]
        );
        assert_eq!(entry["source"], "files");
        assert!(
            entry["notAfter"].as_str().expect("time").ends_with('Z'),
            "{entry}"
        );
        running.stop().await;
    }

    /// A TLS stream over HTTP/2 whose parts the row sends one by one.
    struct Unread {
        parts: tokio::sync::mpsc::Sender<axum::body::Bytes>,
        /// Answers when the relay dropped the body of the stream.
        cut: oneshot::Receiver<()>,
        body: h2::RecvStream,
        /// The connection of the client: nothing is read from the socket unless it is polled.
        client: std::pin::Pin<Box<dyn Future<Output = Result<(), h2::Error>> + Send>>,
    }

    async fn unread_stream() -> Unread {
        let Pki {
            authority, files, ..
        } = pki();
        let (parts, received) = tokio::sync::mpsc::channel::<axum::body::Bytes>(64);
        let (dropped, cut) = oneshot::channel::<()>();
        let ends = Arc::new(std::sync::Mutex::new(Some((received, dropped))));
        let route = get(move || async move {
            let (received, dropped) = ends.lock().expect("lock").take().expect("one request");
            let parts = futures_util::stream::unfold(
                (received, dropped),
                |(mut received, dropped)| async move {
                    let part = received.recv().await?;
                    Some((Ok::<_, std::convert::Infallible>(part), (received, dropped)))
                },
            );
            let mut answer = axum::response::Response::new(axum::body::Body::from_stream(parts));
            answer.extensions_mut().insert(Streamed);
            answer
        });
        let registry = Arc::new(CertRegistry::default());
        let identity = Identity::load(settings(files.source(), true, false), registry, clock())
            .await
            .expect("identity");
        let tls = TlsListener::new(identity, Arc::new(ManualWaiter::new()));
        // sockets that hold little, so that what the client does not take stays with the relay
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_send_buffer_size(1 << 14).expect("buffer");
        socket
            .bind("127.0.0.1:0".parse().expect("address"))
            .expect("bind");
        let listener = socket.listen(8).expect("listen");
        let address = listener.local_addr().expect("address");
        let limits = ListenLimits::api(false, DEFAULT_DRAIN).with_streams();
        let routes = Router::new().route("/events", route);
        tokio::spawn(serve_tls(
            listener,
            routes,
            tls,
            limits,
            std::future::pending(),
        ));

        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(4096).expect("buffer");
        let tcp = socket.connect(address).await.expect("connect");
        let mut config = rustls::ClientConfig::clone(connector(&authority.pem).config());
        config.alpn_protocols = vec![b"h2".to_vec()];
        let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").expect("name"), tcp)
            .await
            .expect("handshake");
        // windows that no row fills: only the socket holds the relay back
        let (send, connection) = h2::client::Builder::new()
            .initial_window_size(1 << 24)
            .initial_connection_window_size(1 << 24)
            .handshake::<_, axum::body::Bytes>(tls)
            .await
            .expect("h2");
        let mut client = Box::pin(connection);
        let request = axum::http::Request::get("https://localhost/events")
            .body(())
            .expect("request");
        let mut send = send.ready().await.expect("ready");
        let (response, _) = send.send_request(request, true).expect("send");
        let response = tokio::select! {
            response = response => response.expect("head"),
            ended = &mut client => panic!("the connection ended: {ended:?}"),
        };
        Unread {
            parts,
            cut,
            body: response.into_body(),
            client,
        }
    }

    /// TLS takes a part into its own buffer while the socket takes nothing: that is no progress of the client, so the
    /// parts that keep coming do not renew the limit of one write.
    #[rstest]
    #[tokio::test]
    async fn a_tls_stream_whose_client_stops_reading_is_cut_while_more_is_sent() {
        let mut stream = unread_stream().await;
        tokio::time::pause();
        let began = tokio::time::Instant::now();
        // more than the sockets hold, less than they and the buffer of TLS hold
        let first = axum::body::Bytes::from(vec![b'x'; 1 << 16]);
        stream.parts.send(first).await.expect("open");
        within_test_timeout("the stream is cut", async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if stream.cut.try_recv() != Err(oneshot::error::TryRecvError::Empty) {
                    break;
                }
                let _ = stream
                    .parts
                    .send(axum::body::Bytes::from_static(b"one more"))
                    .await;
            }
        })
        .await
        .unwrap();
        // virtual time: the limit of one write, with room for what the sockets still take meanwhile
        let cut = began.elapsed();
        let limit = semaffore_http::STREAM_WRITE_TIMEOUT;
        assert!(cut >= limit && cut <= limit.saturating_mul(3), "{cut:?}");
    }

    /// A client that takes something within each limit keeps its stream, however long the backlog of TLS stays.
    #[rstest]
    #[tokio::test]
    async fn a_tls_stream_whose_client_reads_slowly_is_not_cut() {
        let mut stream = unread_stream().await;
        // the sockets are real: a clock that moves on by itself does so while bytes are on their way, past the limit of
        // the write that waits for them. It moves only where this test moves it, held by a blocking task
        tokio::time::pause();
        let (clock, held) = std::sync::mpsc::channel::<()>();
        drop(tokio::task::spawn_blocking(move || held.recv()));
        let began = tokio::time::Instant::now();
        // each part has a limit of its own, so none is larger than what the client takes within one
        for _ in 0..64 {
            let part = axum::body::Bytes::from(vec![b'x'; 1 << 14]);
            stream.parts.send(part).await.expect("open");
        }
        for _ in 0..8 {
            tokio::time::advance(Duration::from_secs(4)).await;
            let mut taken = 0_usize;
            while taken < 1 << 16 {
                // the held clock fires no limit of the relay: only the guard ends a stream that stops sending
                let part = tokio::select! {
                    part = within_test_timeout("the next part of the stream", stream.body.data()) => part.unwrap().expect("open").expect("read"),
                    ended = &mut stream.client => panic!("ended: {ended:?} after {:?}", began.elapsed()),
                };
                taken = taken.saturating_add(part.len());
                stream
                    .body
                    .flow_control()
                    .release_capacity(part.len())
                    .expect("release");
            }
        }
        assert_eq!(
            stream.cut.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
        drop(clock);
    }

    /// A listener of one stream over HTTP/1.1 whose sockets hold little, with a limit of one write too long to end it.
    fn serve_one_stream(
        identity: Identity,
        route: axum::routing::MethodRouter,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let tls = TlsListener::new(identity, Arc::new(ManualWaiter::new()));
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_send_buffer_size(4096).expect("send buffer");
        socket
            .bind("127.0.0.1:0".parse().expect("address"))
            .expect("bind");
        let listener = socket.listen(1).expect("listen");
        let address = listener.local_addr().expect("address");
        let mut limits = ListenLimits::api(false, DEFAULT_DRAIN).with_streams();
        limits.stream_write = Some(Duration::from_secs(600));
        let routes = Router::new().route("/", route);
        let served = tokio::spawn(async move {
            serve_tls(listener, routes, tls, limits, std::future::pending())
                .await
                .expect("serve");
        });
        (address, served)
    }

    /// Takes all that is on the way while the server cannot run, then reads to the end of the connection, which may be a
    /// reset, or to the `!` that ends the frame. The bytes that arrived and what the records among them hold.
    async fn drain(client: tokio_rustls::client::TlsStream<TcpStream>) -> (usize, Vec<u8>) {
        let (tcp, mut session) = client.into_inner();
        let mut tcp = tcp.into_std().expect("std");
        let mut wire = Vec::new();
        let mut chunk = [0; 4096];
        while let Ok(n @ 1..) = std::io::Read::read(&mut tcp, &mut chunk) {
            wire.extend_from_slice(chunk.get(..n).unwrap_or_default());
        }
        let mut tcp = TcpStream::from_std(tcp).expect("tokio");
        let mut read = Vec::new();
        let mut opened = 0;
        loop {
            let mut rest = wire.get(opened..).unwrap_or_default();
            while !rest.is_empty() {
                session.read_tls(&mut rest).expect("records");
                session.process_new_packets().expect("tls");
                // ends with `WouldBlock` once what has arrived is taken
                let _ = std::io::Read::read_to_end(&mut session.reader(), &mut read);
            }
            opened = wire.len();
            if read.contains(&b'!') {
                break;
            }
            let Ok(n @ 1..) = within_test_timeout("more or an end", tcp.read(&mut chunk))
                .await
                .unwrap()
            else {
                break;
            };
            wire.extend_from_slice(chunk.get(..n).unwrap_or_default());
        }
        (wire.len(), read)
    }

    /// The TLS form of the row of the waiting frame in `tests/sse.rs`: the frame is in the buffer of TLS, so no write
    /// takes it up again and only the flush of the writable socket would send it. The stream has that one frame, which
    /// ends in `!`, and then waits.
    #[rstest]
    #[tokio::test]
    async fn a_waiting_tls_frame_does_not_leave_when_the_socket_frees_after_access_ended() {
        use std::sync::atomic::AtomicBool;

        let Pki {
            authority, files, ..
        } = pki();
        let revoked = Arc::new(AtomicBool::new(false));
        let waiting = Arc::new(Notify::new());
        let route = {
            let (revoked, waiting) = (Arc::clone(&revoked), Arc::clone(&waiting));
            get(move || {
                let (revoked, waiting) = (Arc::clone(&revoked), Arc::clone(&waiting));
                async move {
                    // one record of TLS, more than the sockets take at once and by so little that one flush takes the
                    // rest
                    let frame = format!("{}!", "x".repeat((14 << 10) - 1));
                    let frames = futures_util::StreamExt::chain(
                        futures_util::stream::iter([Ok::<_, std::convert::Infallible>(frame)]),
                        futures_util::stream::pending(),
                    );
                    let cut = CutWrite::new(move || {
                        let (revoked, waiting) = (Arc::clone(&revoked), Arc::clone(&waiting));
                        std::future::poll_fn(move |_| {
                            if revoked.load(Ordering::SeqCst) {
                                return std::task::Poll::Ready(());
                            }
                            waiting.notify_one();
                            std::task::Poll::Pending
                        })
                    });
                    let mut answer =
                        axum::response::Response::new(axum::body::Body::from_stream(frames));
                    answer.extensions_mut().insert(Streamed);
                    answer.extensions_mut().insert(cut);
                    answer
                }
            })
        };
        let identity = Identity::load(
            settings(files.source(), false, false),
            Arc::default(),
            clock(),
        )
        .await
        .expect("identity");
        let (address, served) = serve_one_stream(identity, route);

        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(4096).expect("receive buffer");
        let tcp = socket.connect(address).await.expect("connect");
        let mut client = connector(&authority.pem)
            .connect(ServerName::try_from("localhost").expect("name"), tcp)
            .await
            .expect("handshake");
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("request");
        client.flush().await.expect("flush");
        within_test_timeout("a write that waits", waiting.notified())
            .await
            .unwrap();
        revoked.store(true, Ordering::SeqCst);

        let (arrived, read) = drain(client).await;
        // the one record of the frame was on its way, and opens only once it is whole
        assert!(arrived > 4 << 10, "{arrived} bytes arrived");
        assert!(
            !read.contains(&b'!'),
            "the end of the waiting frame arrived, {} bytes in all",
            read.len()
        );
        served.abort();
    }

    /// What one handshake negotiated.
    #[derive(Debug, PartialEq)]
    struct Negotiated {
        suite: CipherSuite,
        group: NamedGroup,
        kind: HandshakeKind,
    }

    fn roots(ca_pem: &str) -> rustls::RootCertStore {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots.add(cert.expect("ca")).expect("root");
        }
        roots
    }

    /// A client with this offer, in this order. It sends a key share for its first group (for a hybrid, also for
    /// the classical part when the client offers that group too).
    fn offering(
        ca_pem: &str,
        version: &'static SupportedProtocolVersion,
        suites: Vec<SupportedCipherSuite>,
        groups: Vec<&'static dyn SupportedKxGroup>,
    ) -> rustls::ClientConfig {
        let roots = roots(ca_pem);
        let provider = CryptoProvider {
            cipher_suites: suites,
            kx_groups: groups,
            ..aws_lc_rs::default_provider()
        };
        rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .expect("versions")
            .with_root_certificates(roots)
            .with_no_client_auth()
    }

    /// One handshake and one request (the client reads the tickets on the way).
    async fn negotiated(address: SocketAddr, config: rustls::ClientConfig) -> Negotiated {
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let tcp = TcpStream::connect(address).await.expect("connect");
        let name = ServerName::try_from("localhost").expect("name");
        let mut tls = connector.connect(name, tcp).await.expect("handshake");
        tls.write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let mut answer = String::new();
        tls.read_to_string(&mut answer).await.expect("read");
        assert!(answer.ends_with("pong"), "{answer}");
        let session = tls.get_ref().1;
        Negotiated {
            suite: session.negotiated_cipher_suite().expect("suite").suite(),
            group: session
                .negotiated_key_exchange_group()
                .map_or(NamedGroup::Unknown(0), SupportedKxGroup::name),
            kind: session.handshake_kind().expect("kind"),
        }
    }

    /// What the listener asks of the processor before it prefers AES.
    fn aes_instructions() -> bool {
        #[cfg(target_arch = "x86_64")]
        return std::arch::is_x86_feature_detected!("aes")
            && std::arch::is_x86_feature_detected!("pclmulqdq")
            && std::arch::is_x86_feature_detected!("sse4.1")
            && std::arch::is_x86_feature_detected!("ssse3");
        #[cfg(target_arch = "aarch64")]
        return std::arch::is_aarch64_feature_detected!("aes")
            && std::arch::is_aarch64_feature_detected!("pmull");
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        return false;
    }

    const AES_FIRST_13: &[SupportedCipherSuite] = &[
        cipher_suite::TLS13_AES_256_GCM_SHA384,
        cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS13_AES_128_GCM_SHA256,
    ];
    const CHACHA_FIRST_13: &[SupportedCipherSuite] = &[
        cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS13_AES_128_GCM_SHA256,
    ];
    const AES_FIRST_12: &[SupportedCipherSuite] = &[
        cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
        cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    ];
    const CHACHA_FIRST_12: &[SupportedCipherSuite] = &[
        cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    ];
    const AES_13: CipherSuite = CipherSuite::TLS13_AES_128_GCM_SHA256;
    const CHACHA_13: CipherSuite = CipherSuite::TLS13_CHACHA20_POLY1305_SHA256;
    const AES_12: CipherSuite = CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256;
    const CHACHA_12: CipherSuite = CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256;

    /// One offer of a client, and what Go's `crypto/tls` (1.27) picks for it on an x86-64 or arm64 machine with AES
    /// instructions. No offer needs a second hello.
    #[rstest]
    #[case::a_tls13_handshake_negotiates_what_go_would_aes_256_first_x25519_first(&TLS13, AES_FIRST_13, &[kx_group::X25519, kx_group::SECP256R1, kx_group::SECP384R1], (AES_13, NamedGroup::X25519))]
    #[case::a_tls13_handshake_negotiates_what_go_would_chacha20_first(&TLS13, CHACHA_FIRST_13, &[kx_group::X25519], (CHACHA_13, NamedGroup::X25519))]
    #[case::a_tls13_handshake_negotiates_what_go_would_the_share_is_for_p384_no_retry(&TLS13, AES_FIRST_13, &[kx_group::SECP384R1, kx_group::X25519], (AES_13, NamedGroup::secp384r1))]
    #[case::a_tls13_handshake_negotiates_what_go_would_p256_first(&TLS13, AES_FIRST_13, &[kx_group::SECP256R1, kx_group::X25519, kx_group::SECP384R1], (AES_13, NamedGroup::secp256r1))]
    #[case::a_tls13_handshake_negotiates_what_go_would_p384_alone(&TLS13, AES_FIRST_13, &[kx_group::SECP384R1], (AES_13, NamedGroup::secp384r1))]
    #[case::a_tls13_handshake_negotiates_what_go_would_a_hybrid_comes_first(&TLS13, AES_FIRST_13, &[kx_group::X25519, kx_group::SECP256R1MLKEM768], (AES_13, NamedGroup::secp256r1MLKEM768))]
    #[case::a_tls13_handshake_negotiates_what_go_would_x25519mlkem768(&TLS13, AES_FIRST_13, &[kx_group::X25519MLKEM768, kx_group::X25519], (AES_13, NamedGroup::X25519MLKEM768))]
    #[case::a_tls12_handshake_negotiates_what_go_would_aes_256_first(&TLS12, AES_FIRST_12, &[kx_group::X25519, kx_group::SECP384R1], (AES_12, NamedGroup::X25519))]
    #[case::a_tls12_handshake_negotiates_what_go_would_chacha20_first(&TLS12, CHACHA_FIRST_12, &[kx_group::SECP256R1, kx_group::SECP384R1], (CHACHA_12, NamedGroup::secp256r1))]
    #[case::a_tls12_handshake_negotiates_what_go_would_p384_alone(&TLS12, AES_FIRST_12, &[kx_group::SECP384R1], (AES_12, NamedGroup::secp384r1))]
    #[tokio::test]
    async fn a_handshake_negotiates_what_go_would(
        #[case] version: &'static SupportedProtocolVersion,
        #[case] suites: &[SupportedCipherSuite],
        #[case] groups: &[&'static dyn SupportedKxGroup],
        #[case] want: (CipherSuite, NamedGroup),
    ) {
        let pki = pki();
        let running = started(pki.files.source(), false).await;
        let client = offering(
            &pki.authority.pem,
            version,
            suites.to_vec(),
            groups.to_vec(),
        );
        let got = negotiated(running.address, client).await;
        let (suite, group) = want;
        // without AES instructions the listener, as Go, puts ChaCha20 first
        let suite = match suite {
            AES_13 if !aes_instructions() => CHACHA_13,
            AES_12 if !aes_instructions() => CHACHA_12,
            suite => suite,
        };
        let want = Negotiated {
            suite,
            group,
            kind: HandshakeKind::Full,
        };
        assert_eq!(got, want);
        running.stop().await;
    }

    #[rstest]
    #[case::tls13(&TLS13, NamedGroup::secp384r1)]
    // a resumed TLS 1.2 handshake exchanges no key, so it names no group
    #[case::tls12(&TLS12, NamedGroup::Unknown(0))]
    #[tokio::test]
    async fn a_client_that_comes_back_resumes_its_session(
        #[case] version: &'static SupportedProtocolVersion,
        #[case] group_again: NamedGroup,
    ) {
        let pki = pki();
        let running = started(pki.files.source(), false).await;
        let client = offering(
            &pki.authority.pem,
            version,
            aws_lc_rs::ALL_CIPHER_SUITES.to_vec(),
            vec![kx_group::X25519, kx_group::SECP384R1],
        );
        // the same client with another first classical group, so another of the listener's configurations answers. It
        // offers its session only under the verifier, the client credentials and the store it got it with
        let mut client = client;
        let mut again = offering(
            &pki.authority.pem,
            version,
            aws_lc_rs::ALL_CIPHER_SUITES.to_vec(),
            vec![kx_group::SECP384R1, kx_group::X25519],
        );
        let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> =
            rustls::client::WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots(&pki.authority.pem)),
                Arc::new(aws_lc_rs::default_provider()),
            )
            .build()
            .expect("verifier");
        for config in [&mut client, &mut again] {
            config
                .dangerous()
                .set_certificate_verifier(Arc::clone(&verifier));
        }
        again.client_auth_cert_resolver = Arc::clone(&client.client_auth_cert_resolver);
        again.resumption = client.resumption.clone();
        let first = negotiated(running.address, client).await;
        let second = negotiated(running.address, again).await;
        assert_eq!(
            (first.kind, first.group, second.kind, second.group),
            (
                HandshakeKind::Full,
                NamedGroup::X25519,
                HandshakeKind::Resumed,
                group_again
            )
        );
        running.stop().await;
    }

    /// The answer of one request: how the handshake went, and the TLS 1.3 tickets the client was sent.
    async fn came(address: SocketAddr, config: &Arc<rustls::ClientConfig>) -> (HandshakeKind, u32) {
        let connector = tokio_rustls::TlsConnector::from(Arc::clone(config));
        let tcp = TcpStream::connect(address).await.expect("connect");
        let name = ServerName::try_from("localhost").expect("name");
        let mut tls = connector.connect(name, tcp).await.expect("handshake");
        tls.write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let mut answer = String::new();
        tls.read_to_string(&mut answer).await.expect("read");
        assert!(answer.ends_with("pong"), "{answer}");
        let session = tls.get_ref().1;
        (
            session.handshake_kind().expect("kind"),
            session.tls13_tickets_received(),
        )
    }

    /// Far more clients than any per-session store of the server would hold: each keeps only its own ticket, comes
    /// back in another order and resumes, also after the certificate files were reloaded. One ticket a handshake.
    #[rstest]
    #[case::tls13(&TLS13, 1)]
    #[case::tls12(&TLS12, 0)]
    #[tokio::test]
    async fn every_one_of_a_thousand_clients_resumes_in_any_order(
        #[case] version: &'static SupportedProtocolVersion,
        #[case] tickets: u32,
    ) {
        const CLIENTS: usize = 1000;
        // coprime to CLIENTS: visits every client once, far from the order of the first round
        const STRIDE: usize = 617;
        // handshakes in flight at once
        const AT_ONCE: usize = 16;

        let Pki {
            authority, files, ..
        } = pki();
        let running = started(files.source(), false).await;
        let offer = offering(
            &authority.pem,
            version,
            aws_lc_rs::ALL_CIPHER_SUITES.to_vec(),
            vec![kx_group::X25519],
        );
        let clients: Vec<_> = (0..CLIENTS)
            .map(|_| {
                let mut own = offer.clone();
                own.resumption = rustls::client::Resumption::in_memory_sessions(8);
                Arc::new(own)
            })
            .collect();
        for some in clients.chunks(AT_ONCE) {
            let got = some.iter().map(|client| came(running.address, client));
            for got in futures_util::future::join_all(got).await {
                assert_eq!(got, (HandshakeKind::Full, tickets), "first");
            }
        }

        // a new certificate is picked up between the two visits
        let before = peer_certificate(running.address, &authority.pem).await;
        let (cert, key) = leaf(&authority);
        files.write(&cert, &key);
        until("the loop waits", || running.waiter.waits() > 0).await;
        running.waiter.tick();
        let renewed = der_of(&cert);
        assert_ne!(before, renewed);
        within_test_timeout("the new certificate is served", async {
            while peer_certificate(running.address, &authority.pem).await != renewed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let order: Vec<_> = (0..CLIENTS)
            .map(|turn| &clients[turn.saturating_mul(STRIDE) % CLIENTS])
            .collect();
        let mut full = 0_usize;
        for some in order.chunks(AT_ONCE) {
            let got = some.iter().map(|client| came(running.address, client));
            for (kind, got) in futures_util::future::join_all(got).await {
                full = full.saturating_add(usize::from(kind != HandshakeKind::Resumed));
                assert_eq!(got, tickets, "tickets of a return");
            }
        }
        assert_eq!(full, 0, "full handshakes of {CLIENTS} returns");
        running.stop().await;
    }

    /// A TLS listener on `source` as `shaped` makes it.
    async fn shaped(
        source: CertSource,
        http2: bool,
        shaped: impl FnOnce(TlsListener) -> TlsListener,
    ) -> Running {
        let limits = ListenLimits::api(false, DEFAULT_DRAIN);
        served_with(source, http2, limits, shaped).await
    }

    /// [`shaped`] with the limits of the listener.
    async fn served_with(
        source: CertSource,
        http2: bool,
        limits: ListenLimits,
        shaped: impl FnOnce(TlsListener) -> TlsListener,
    ) -> Running {
        let registry = Arc::new(CertRegistry::default());
        let settings = settings(source, http2, false);
        let identity = Identity::load(settings, Arc::clone(&registry), clock())
            .await
            .expect("identity");
        let waiter = Arc::new(ManualWaiter::new());
        let tls = shaped(TlsListener::new(
            identity,
            Arc::<ManualWaiter>::clone(&waiter),
        ));
        let failures = tls.failures();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            serve_tls(listener, routes(None), tls, limits, async {
                let _ = stopped.await;
            })
            .await
            .expect("served to the stop");
        });
        Running {
            address,
            registry,
            waiter,
            failures,
            stop: Some(stop),
            task,
        }
    }

    #[rstest]
    #[case::offering_http2(true, reqwest::Version::HTTP_2)]
    #[case::http11_alone(false, reqwest::Version::HTTP_11)]
    #[tokio::test]
    async fn tls_listener_new(#[case] http2: bool, #[case] want: reqwest::Version) {
        let pki = pki();
        let running = shaped(pki.files.source(), http2, |tls| tls).await;
        let client = client(&pki.authority.pem, running.address, false);
        let answer = client.get(url(running.address, "/ping")).send().await;
        assert_eq!(answer.expect("answer").version(), want);
        running.stop().await;
    }

    /// What the one client of a listener does, and what becomes of it.
    #[derive(Clone, Copy, PartialEq)]
    enum Asker {
        Served,
        Cut,
        /// Says nothing while longer than the default limit passes.
        Kept,
    }

    /// net/http `tlsHandshakeTimeout`: the smallest of the header, read and write timeouts the listener is served
    /// with. `write`: the write timeout in seconds.
    #[rstest]
    #[case::still_in_time(60, 9, 0)]
    #[case::past_the_header_timeout(60, 11, 1)]
    #[case::within_a_shorter_write_timeout(5, 4, 0)]
    #[case::past_a_shorter_write_timeout(5, 6, 1)]
    #[tokio::test]
    async fn the_default_handshake_timeout(
        #[case] write: u64,
        #[case] seconds: u64,
        #[case] cut: u64,
    ) {
        let pki = pki();
        let limits = ListenLimits {
            write: Some(Duration::from_secs(write)),
            ..ListenLimits::api(false, DEFAULT_DRAIN)
        };
        let running = served_with(pki.files.source(), true, limits, |tls| tls).await;
        let served = async || {
            let client = client(&pki.authority.pem, running.address, false);
            let answer = client.get(url(running.address, "/ping")).send().await;
            assert_eq!(answer.expect("answer").status(), reqwest::StatusCode::OK);
        };
        // held from before the connection: a slow machine adds nothing to the age of the handshake
        let held = hold_clock();
        let silent = TcpStream::connect(running.address).await.expect("connect");
        // accepted after the silent one, whose time therefore runs
        served().await;
        tokio::time::advance(Duration::from_secs(seconds)).await;
        // the listener has had its turn since
        served().await;
        assert_eq!(running.failures.load(Ordering::SeqCst), cut);
        drop(held);
        drop(silent);
        running.stop().await;
    }

    #[rstest]
    #[case::a_client_with_time_to_finish(test_timeout(), Asker::Served)]
    #[case::a_silent_client_with_no_time_at_all(Duration::ZERO, Asker::Cut)]
    #[case::a_silent_client_past_a_short_limit(Duration::from_millis(50), Asker::Cut)]
    #[case::a_silent_client_within_a_long_limit(Duration::from_hours(1), Asker::Kept)]
    #[tokio::test]
    async fn tls_listener_with_handshake_timeout(#[case] limit: Duration, #[case] asker: Asker) {
        let pki = pki();
        let running = shaped(pki.files.source(), true, |tls| {
            tls.with_handshake_timeout(limit)
        })
        .await;
        let served = async || {
            let client = client(&pki.authority.pem, running.address, false);
            let answer = client.get(url(running.address, "/ping")).send().await;
            assert_eq!(answer.expect("answer").status(), reqwest::StatusCode::OK);
        };
        match asker {
            Asker::Served => served().await,
            Asker::Cut => {
                let mut silent = TcpStream::connect(running.address).await.expect("connect");
                let mut rest = Vec::new();
                let read = within_test_timeout(
                    "the server closes the connection",
                    silent.read_to_end(&mut rest),
                )
                .await
                .unwrap();
                assert!(matches!(read, Ok(0)), "{read:?}");
            }
            Asker::Kept => {
                let silent = TcpStream::connect(running.address).await.expect("connect");
                // accepted after the silent one, whose time therefore runs
                served().await;
                let held = hold_clock();
                tokio::time::advance(Duration::from_secs(60)).await;
                // the listener has had its turn since
                served().await;
                let kept = silent
                    .try_read(&mut [0_u8; 1])
                    .map_err(|error| error.kind());
                assert_eq!(kept, Err(std::io::ErrorKind::WouldBlock));
                drop(held);
            }
        }
        let cut = u64::from(asker == Asker::Cut);
        until("the failures are counted", || {
            running.failures.load(Ordering::SeqCst) == cut
        })
        .await;
        running.stop().await;
    }

    /// `silent`: connections made first that never speak; `closed`: how many handshakes the listener gives up so that
    /// the clients are served.
    #[rstest]
    #[case::one_client_at_a_bound_of_one(1, 1, 0, 0)]
    #[case::more_clients_than_the_bound_wait_their_turn(1, 8, 0, 0)]
    #[case::fewer_clients_than_the_bound(1024, 8, 0, 0)]
    #[case::a_silent_handshake_that_fills_the_bound_gives_way(1, 1, 1, 1)]
    #[case::a_silent_handshake_within_the_bound_is_left(2, 1, 1, 0)]
    #[tokio::test]
    async fn tls_listener_with_max_pending_handshakes(
        #[case] bound: usize,
        #[case] count: usize,
        #[case] silent: usize,
        #[case] closed: u64,
    ) {
        let pki = pki();
        let running = shaped(pki.files.source(), true, |tls| {
            // far off: only the bound ends a silent handshake
            tls.with_handshake_timeout(Duration::from_hours(24))
                .with_max_pending_handshakes(NonZeroUsize::new(bound).expect("a count"))
        })
        .await;
        // held, so no handshake of a client grows old on a slow machine; the clock moves only where a silent handshake
        // has to grow old enough to give way
        let held = hold_clock();
        // open until the row ends
        let _quiet = futures_util::future::join_all(
            (0..silent)
                .map(|_| async { TcpStream::connect(running.address).await.expect("connect") }),
        )
        .await;
        let asks = (0..count).map(|_| {
            let client = client(&pki.authority.pem, running.address, false);
            let url = url(running.address, "/ping");
            async move { client.get(url).send().await.map(|answer| answer.status()) }
        });
        let answers = tokio::spawn(futures_util::future::join_all(asks));
        let answered = async {
            let mut passed = 0_u8;
            while silent > 0
                && running.failures.load(Ordering::Relaxed) == 0
                && !answers.is_finished()
            {
                // far past the grace age of a handshake, far short of its time limit
                if passed < 60 {
                    tokio::time::advance(Duration::from_secs(1)).await;
                    passed = passed.saturating_add(1);
                }
                tokio::task::yield_now().await;
            }
            answers.await
        };
        // the guard is a thread, so it ends the wait while the clock is held
        let statuses = within_test_timeout("every client is answered", answered)
            .await
            .unwrap()
            .expect("task");
        for status in statuses {
            assert_eq!(status.expect("answer"), reqwest::StatusCode::OK);
        }
        assert_eq!(running.failures.load(Ordering::Relaxed), closed);
        drop(held);
        running.stop().await;
    }

    mod serve_tls {
        use super::{client, pki, started, url};
        use rstest::rstest;

        #[rstest]
        #[case::a_route("/ping", reqwest::StatusCode::OK)]
        #[case::no_such_path("/nothing", reqwest::StatusCode::NOT_FOUND)]
        #[tokio::test]
        async fn routes(#[case] path: &str, #[case] want: reqwest::StatusCode) {
            let pki = pki();
            let running = started(pki.files.source(), true).await;
            let client = client(&pki.authority.pem, running.address, false);
            let answer = client.get(url(running.address, path)).send().await;
            assert_eq!(answer.expect("answer").status(), want);
            running.stop().await;
        }
    }

    mod serve_any {
        use super::{
            Arc, DEFAULT_DRAIN, Identity, ListenLimits, ManualWaiter, SocketAddr, TcpListener,
            TlsListener, client, clock, oneshot, pki, routes, serve_any, settings,
        };
        use rstest::rstest;

        /// `tls`: whether the listener is given a pair; `scheme`: what the client speaks.
        #[rstest]
        #[case::cleartext(false, "http", reqwest::StatusCode::OK)]
        #[case::over_tls(true, "https", reqwest::StatusCode::OK)]
        #[case::cleartext_to_a_tls_listener(true, "http", reqwest::StatusCode::BAD_REQUEST)]
        #[tokio::test]
        async fn protocol(
            #[case] tls: bool,
            #[case] scheme: &str,
            #[case] want: reqwest::StatusCode,
        ) {
            let pki = pki();
            let settings = settings(pki.files.source(), true, false);
            let identity = Identity::load(settings, Arc::default(), clock())
                .await
                .expect("identity");
            let tls = tls.then(|| TlsListener::new(identity, Arc::new(ManualWaiter::new())));
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let port = listener.local_addr().expect("address").port();
            let (stop, stopped) = oneshot::channel::<()>();
            let limits = ListenLimits::api(false, DEFAULT_DRAIN);
            let task = tokio::spawn(serve_any(listener, routes(None), tls, limits, async {
                let _ = stopped.await;
            }));
            let address = SocketAddr::from(([127, 0, 0, 1], port));
            let client = client(&pki.authority.pem, address, false);
            let answer = client
                .get(format!("{scheme}://localhost:{port}/ping"))
                .send()
                .await;
            assert_eq!(answer.expect("answer").status(), want);
            drop(stop);
            task.await.expect("joined").expect("served");
        }
    }
}
