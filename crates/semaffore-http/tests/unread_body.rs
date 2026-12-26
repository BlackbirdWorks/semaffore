//! Over HTTP/1.1 an answer after which the relay closes the connection says `Connection: close`, and a connection
//! that stays carries no such header (semaphore `CloseUnreadBody`, `net/http` `chunkWriter.writeHeader`). A client
//! that disconnects does not end the store call of its lookup.

#[cfg(test)]
mod rows {
    use std::collections::{BTreeMap, HashSet};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::Router;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::routing;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use futures_util::StreamExt as _;
    use semaffore_config::ApiKey;
    use semaffore_core::{
        BoxFuture, CallBound, Command, ConnStates, InProcess, Registry, Reply, SegmentSetup,
        SegmentsHandle, Snapshot, Status, Store, StoreError,
    };
    use semaffore_eval::Queries;
    use semaffore_http::{
        AppState, COLLECT, CollectLimits, DEFAULT_DRAIN, ListenLimits, Settings, router, serve_any,
    };
    use semaffore_testhelpers::{FixedClock, ManualTicker};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;

    /// The key of the one flag set.
    const KEY: &str = "dW5yZWFkLWJvZHkta2V5";
    const ONE: &str = "/ofrep/v1/evaluate/flags/gated";
    const BULK: &str = "/ofrep/v1/evaluate/flags";
    const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7"}}"#;
    /// Over the limit of an evaluation body (64 KiB).
    const OVER: usize = 100_000;
    /// Under it.
    const UNDER: usize = 60_000;
    /// Over what `net/http` takes of an unread body.
    const HUGE: usize = 300_000;

    /// A store whose calls answer when the test lets them.
    struct Gated {
        gate: Semaphore,
        open: AtomicBool,
        calls: AtomicUsize,
        entered: Semaphore,
    }

    impl Store for Gated {
        fn round_trip<'a>(
            &'a self,
            commands: &'a [Command],
        ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.entered.add_permits(1);
                if !self.open.load(Ordering::SeqCst)
                    && let Ok(permit) = self.gate.acquire().await
                {
                    permit.forget();
                }
                Ok(commands
                    .iter()
                    .map(|command| {
                        Ok(match command {
                            Command::Members { ids, .. } => {
                                Reply::Flags(ids.iter().map(|_| true).collect())
                            }
                            Command::Exists { .. } => Reply::Exists(true),
                        })
                    })
                    .collect())
            })
        }

        fn members<'a>(
            &'a self,
            _key: &'a str,
        ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
            Box::pin(async { Ok(None) })
        }

        fn version<'a>(
            &'a self,
            _key: &'a str,
        ) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
            Box::pin(async { Ok(None) })
        }
    }

    fn key() -> String {
        String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap()
    }

    /// The main port with one flag set whose flag asks the store.
    async fn serve(open: bool, h2: bool) -> (SocketAddr, Arc<Gated>) {
        let store = Arc::new(Gated {
            gate: Semaphore::new(0),
            open: AtomicBool::new(open),
            calls: AtomicUsize::new(0),
            entered: Semaphore::new(0),
        });
        let shared: Arc<dyn Store> = Arc::<Gated>::clone(&store);
        let setup = SegmentSetup {
            call: CallBound::default(),
            states: ConnStates::default(),
            stores: BTreeMap::from([("v".to_owned(), shared)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        };
        let document =
            semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
                "segments:\n  - {name: beta, connection: v, mode: lookup, lru: {hold: false}}\n",
            ))
            .unwrap();
        let flags = semaffore_testhelpers::flags(
            "gated:\n  variations: {on: true, off: false}\n  targeting:\n    - name: beta\n      query: 'targetingKey in segment(\"beta\")'\n      variation: on\n  defaultRule: {variation: off}\n",
        )
        .unwrap()
        .0;
        let queries = Queries::for_flags(flags.values());
        let terms: BTreeMap<_, _> = flags
            .iter()
            .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
            .collect();
        let set = semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            vec![ApiKey::from(key())],
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        )
        .with_segments(
            terms,
            Some(SegmentsHandle(Arc::new(setup.build(&document.segments)))),
        );
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(vec![set]));
        let app = router(AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings {
                in_process: Some(Arc::new(InProcess::default())),
                collector: CollectLimits {
                    body_bytes: 70_000,
                    ..CollectLimits::default()
                },
                ..Settings::default()
            }),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve_any(
            listener,
            app,
            None,
            ListenLimits::api(h2, DEFAULT_DRAIN),
            std::future::pending::<()>(),
        ));
        (address, store)
    }

    struct Sent<'a> {
        line: &'a str,
        kind: &'a str,
        key: bool,
        chunked: bool,
        expect: bool,
        body: Vec<u8>,
    }

    fn post(path: &str, pad: usize) -> Sent<'_> {
        let mut body = CONTEXT.as_bytes().to_vec();
        body.resize(body.len().max(pad), b' ');
        Sent {
            line: path,
            kind: "application/json",
            key: true,
            chunked: false,
            expect: false,
            body,
        }
    }

    impl Sent<'_> {
        fn bytes(&self) -> Vec<u8> {
            let mut head = format!(
                "POST {} HTTP/1.1\r\nHost: x\r\nContent-Type: {}\r\n",
                self.line, self.kind
            );
            if self.key {
                head = head + "X-API-Key: " + &key() + "\r\n";
            }
            if self.expect {
                head.push_str("Expect: 100-continue\r\n");
            }
            let framing = if self.chunked {
                "Transfer-Encoding: chunked\r\n\r\n".to_owned()
            } else {
                format!("Content-Length: {}\r\n\r\n", self.body.len())
            };
            head.push_str(&framing);
            let mut bytes = head.into_bytes();
            if self.chunked {
                bytes.extend(format!("{:x}\r\n", self.body.len()).into_bytes());
                bytes.extend(&self.body);
                bytes.extend(b"\r\n0\r\n\r\n");
            } else {
                bytes.extend(&self.body);
            }
            bytes
        }
    }

    /// The status line and whether the answer says `Connection: close`; `None` when the connection gave none.
    async fn answer<R: tokio::io::AsyncBufRead + Unpin>(from: &mut R) -> Option<(u16, bool)> {
        let mut line = String::new();
        if from.read_line(&mut line).await.unwrap_or(0) == 0 {
            return None;
        }
        let status = line.split(' ').nth(1).unwrap().parse().unwrap();
        let (mut close, mut length) = (false, 0);
        loop {
            line.clear();
            if from.read_line(&mut line).await.unwrap() == 0 {
                return None;
            }
            if line == "\r\n" {
                break;
            }
            let lower = line.to_ascii_lowercase();
            close |= lower == "connection: close\r\n";
            if let Some(value) = lower.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        from.read_exact(&mut body).await.unwrap();
        Some((status, close))
    }

    struct Case {
        name: &'static str,
        sent: Sent<'static>,
        status: u16,
        closes: bool,
    }

    #[cfg(test)]
    fn cases() -> Vec<Case> {
        let case = |name, sent, status, closes| Case {
            name,
            sent,
            status,
            closes,
        };
        let chunked = |sent: Sent<'static>| Sent {
            chunked: true,
            ..sent
        };
        let text = |sent: Sent<'static>| Sent {
            kind: "text/plain",
            ..sent
        };
        let unkeyed = |sent: Sent<'static>| Sent { key: false, ..sent };
        let expecting = |sent: Sent<'static>| Sent {
            expect: true,
            ..sent
        };
        vec![
            case(
                "a declared length over the limit",
                post(ONE, OVER),
                400,
                true,
            ),
            case(
                "a declared length over the limit, bulk",
                post(BULK, OVER),
                400,
                true,
            ),
            case(
                "a chunked body over the limit",
                chunked(post(ONE, OVER)),
                400,
                true,
            ),
            case(
                "a chunked body over the limit, bulk",
                chunked(post(BULK, OVER)),
                400,
                true,
            ),
            case("another content type", text(post(ONE, UNDER)), 400, false),
            case(
                "another content type, bulk",
                text(post(BULK, UNDER)),
                400,
                false,
            ),
            case(
                "another content type, chunked",
                text(chunked(post(ONE, UNDER))),
                400,
                false,
            ),
            case(
                "another content type, chunked and huge",
                text(chunked(post(ONE, HUGE))),
                400,
                true,
            ),
            case("no key, with a body", unkeyed(post(ONE, UNDER)), 401, true),
            case(
                "a flag configuration over the limit",
                post("/v1/flag/configuration", 2_000_000),
                413,
                true,
            ),
            case(
                "collected data over the limit",
                post(COLLECT, OVER),
                413,
                true,
            ),
            case("an unknown path", post("/nowhere", UNDER), 404, false),
            case(
                "an unknown path, a huge body",
                post("/nowhere", HUGE),
                404,
                true,
            ),
            case(
                "a client that waits for 100 Continue",
                expecting(text(post(ONE, UNDER))),
                400,
                true,
            ),
        ]
    }

    #[tokio::test]
    async fn the_header_is_on_an_answer_exactly_when_the_connection_closes() {
        let (address, _) = serve(true, false).await;
        let mut failures = Vec::new();
        for case in cases() {
            let stream = TcpStream::connect(address).await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut read = BufReader::new(read);
            let bytes = case.sent.bytes();
            let next = post(ONE, 0).bytes();
            // the answer is read while the body is written: a refused body is not waited for
            let writing = tokio::spawn(async move {
                // a connection that closes may refuse the rest
                let _ = write.write_all(&bytes).await;
                write
            });
            let first = answer(&mut read).await;
            let mut write = writing.await.unwrap();
            let _ = write.write_all(&next).await;
            let got = (first, answer(&mut read).await);
            let next = (!case.closes).then_some((200, false));
            let want = (Some((case.status, case.closes)), next);
            if got != want {
                failures.push(format!("{}: want {want:?}, got {got:?}", case.name));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    async fn an_http2_answer_to_a_body_over_the_limit_has_no_connection_header() {
        let (address, _) = serve(true, true).await;
        let stream = TcpStream::connect(address).await.unwrap();
        let (send, connection) = h2::client::handshake(stream).await.unwrap();
        tokio::spawn(connection);
        let request = axum::http::Request::post(format!("http://x{ONE}"))
            .header("content-type", "application/json")
            .header("content-length", OVER)
            .header("x-api-key", key())
            .body(())
            .unwrap();
        let mut send = send.ready().await.unwrap();
        let (response, _body) = send.send_request(request, false).unwrap();
        let response = response.await.unwrap();
        let header = response.headers().get("connection");
        assert_eq!((response.status().as_u16(), header), (400, None));
    }

    #[tokio::test]
    async fn a_client_that_disconnects_leaves_its_lookup_running() {
        let (address, store) = serve(false, false).await;
        let request = post(ONE, 0).bytes();
        let mut leaver = TcpStream::connect(address).await.unwrap();
        leaver.write_all(&request).await.unwrap();
        store.entered.acquire().await.unwrap().forget();
        // the relay closes its side once it has dropped the request
        leaver.shutdown().await.unwrap();
        let mut rest = Vec::new();
        let _ = leaver.read_to_end(&mut rest).await;
        assert_eq!(rest, b"", "no answer");
        store.gate.add_permits(1);
        store.open.store(true, Ordering::SeqCst);
        let stream = TcpStream::connect(address).await.unwrap();
        let mut stream = BufReader::new(stream);
        stream.write_all(&request).await.unwrap();
        let got = answer(&mut stream).await;
        assert_eq!(
            (got, store.calls.load(Ordering::SeqCst)),
            (Some((200, false)), 1)
        );
    }

    /// Reads the first piece of the body and refuses the request, as a handler does that runs out of room.
    async fn reads_a_piece(body: Body) -> StatusCode {
        let _ = body.into_data_stream().next().await;
        StatusCode::SERVICE_UNAVAILABLE
    }

    /// Refuses the request with its body not looked at.
    async fn reads_nothing(_: Body) -> StatusCode {
        StatusCode::SERVICE_UNAVAILABLE
    }

    /// Only a client that was never told to send is not waited for: one that asked for `100 Continue` and got it
    /// keeps its connection, and so does one whose `Expect` asks for something else.
    #[tokio::test]
    async fn the_body_is_taken_unless_the_client_still_waits_for_100_continue() {
        struct Case {
            name: &'static str,
            path: &'static str,
            expect: &'static str,
            told: bool,
            closes: bool,
        }
        let case = |name, path, expect, told, closes| Case {
            name,
            path,
            expect,
            told,
            closes,
        };
        let cases = [
            case("told to send", "/piece", "100-continue", true, false),
            case(
                "told to send, any case",
                "/piece",
                "100-Continue",
                true,
                false,
            ),
            case("never told", "/nothing", "100-continue", false, true),
            case("another expectation", "/nothing", "other", false, false),
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/piece", routing::post(reads_a_piece))
            .route("/nothing", routing::post(reads_nothing));
        tokio::spawn(serve_any(
            listener,
            app,
            None,
            ListenLimits::api(false, DEFAULT_DRAIN),
            std::future::pending::<()>(),
        ));
        let mut failures = Vec::new();
        for case in cases {
            let stream = TcpStream::connect(address).await.unwrap();
            let mut stream = BufReader::new(stream);
            let head = format!(
                "POST {} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nExpect: {}\r\n\r\n",
                case.path, case.expect
            );
            let body = b"1\r\na\r\n1\r\nb\r\n0\r\n\r\n";
            stream.write_all(head.as_bytes()).await.unwrap();
            if case.told {
                let told = answer(&mut stream).await;
                assert_eq!(told, Some((100, false)), "{}", case.name);
                stream.write_all(body).await.unwrap();
            } else if !case.closes {
                stream.write_all(body).await.unwrap();
            }
            let got = answer(&mut stream).await;
            let want = Some((503, case.closes));
            if got != want {
                failures.push(format!("{}: want {want:?}, got {got:?}", case.name));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
}
