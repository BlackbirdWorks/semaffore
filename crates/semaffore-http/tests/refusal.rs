//! The refusal of a wrong or missing API key: its answer, and everything it must not reach (the body, the log, the
//! segment store, the usage ledger). The public surface is the router of the main port and its listener.

#[cfg(test)]
mod rows {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::{Request, State};
    use axum::http::{HeaderValue, StatusCode, Uri, header};
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use http_body_util::BodyExt;
    use proptest::prelude::*;
    use semaffore_config::ApiKey;
    use semaffore_core::{CallBound, ConnStates, SegmentSetup, Store};
    use semaffore_core::{InProcess, UsageLedger};
    use semaffore_core::{Registry, SegmentsHandle, Snapshot, Status};
    use semaffore_eval::Queries;
    use semaffore_http::COLLECT;
    use semaffore_http::Refusal;
    use semaffore_http::{AppState, MainRoute, MainService, Settings, router};
    use semaffore_http::{ListenLimits, serve_any};
    use semaffore_http::{evaluate_bulk, evaluate_one};
    use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, capture_all_logs};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tower::{Service, ServiceExt};

    /// A refusal row: its name, the credential lines, the body and the refusal.
    type Row<'a> = (&'a str, Vec<(&'a str, &'a [u8])>, &'a str, Refusal);

    /// The key of the one flag set.
    const KEY: &str = "cmVmdXNhbC1rZXk=";
    /// A key that no flag set has, of the same length.
    const WRONG: &str = "cmVmdXNhbC1ub3A=";
    /// A UUID-shaped flag set key.
    const PLAIN: &str = "M2YyYTljMWUtN2I0ZC00ZThhLTljNjEtMGQ1ZThmMmE3Yjkz";
    /// An admin key that no flag set has.
    const ADMIN: &str = "OWIxZDRjN2EtMmU2My00ZjBiLWE4MTUtNmMzZTlkMjBmNGEx";
    /// A key that is a flag set key and, in the rows, an admin key.
    const SHARED: &str = "NWU4YzBhMmYtOTFkNy00YjM2LThmNGEtYzJiN2U2MTlkMDM1";
    /// A key of the same length that nothing holds.
    const OTHER: &str = "YzRhNzFmNTgtMGQyYi00OTYzLWI3ZTItOTFmMGE4ZDNjNTZl";
    const ONE: &str = "/ofrep/v1/evaluate/flags/gated";
    const BULK: &str = "/ofrep/v1/evaluate/flags";
    const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7"}}"#;
    const BODY_KEY: &str = r#"{"message":"Unauthorized"}
"#;
    const BODY_BEARER: &str = r#"{"message":"authenticating the API key: code=401, message=invalid key"}
"#;
    const BODY_MISSING: &str = r#"{"message":"missing value in request header"}
"#;
    const BODY_INVALID: &str = r#"{"message":"invalid value in request header"}
"#;

    fn decoded(key: &str) -> String {
        String::from_utf8(STANDARD.decode(key).expect("base64")).expect("text")
    }

    struct Relay {
        app: MainService<Router>,
        state: AppState,
        store: Arc<MemoryStore>,
        ledger: Arc<UsageLedger>,
    }

    /// One keyed flag set whose flag asks a segment store, with a usage ledger.
    fn relay() -> Relay {
        let store = Arc::new(MemoryStore::new());
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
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
                "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
            ))
            .expect("segments");
        let flags = semaffore_testhelpers::flags(
            "gated:\n  variations: {on: true, off: false}\n  targeting:\n    - name: beta\n      query: 'targetingKey in segment(\"beta\")'\n      variation: on\n  defaultRule: {variation: off}\n",
        )
        .expect("flags")
        .0;
        let queries = Queries::for_flags(flags.values());
        let terms: BTreeMap<_, _> = flags
            .iter()
            .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
            .collect();
        let set = semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            vec![ApiKey::from(decoded(KEY))],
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
        let ledger = Arc::new(UsageLedger::new());
        let state = AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings {
                usage: Some(Arc::clone(&ledger)),
                in_process: Some(Arc::new(InProcess::default())),
                ..Settings::default()
            }),
        };
        let app = router(state.clone());
        Relay {
            app,
            state,
            store,
            ledger,
        }
    }

    fn post(path: &str, lines: &[(&str, &[u8])]) -> Request {
        let mut request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(CONTEXT))
            .expect("request");
        for &(name, value) in lines {
            request.headers_mut().append(
                axum::http::HeaderName::from_bytes(name.as_bytes()).expect("name"),
                HeaderValue::from_bytes(value).expect("value"),
            );
        }
        request
    }

    async fn answer(app: &MainService<Router>, request: Request) -> (StatusCode, String) {
        let response = match app.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = response.into_body().collect().await.expect("body");
        (
            status,
            String::from_utf8_lossy(&body.to_bytes()).into_owned(),
        )
    }

    #[tokio::test]
    async fn the_refusals_are_the_bytes_of_semaphore() {
        let relay = relay();
        let wrong = decoded(WRONG);
        let bearer = format!("Bearer {wrong}");
        let rows: [Row<'_>; 4] = [
            (
                "wrong x-api-key",
                vec![("x-api-key", wrong.as_bytes())],
                BODY_KEY,
                Refusal::Key,
            ),
            (
                "wrong bearer",
                vec![("authorization", bearer.as_bytes())],
                BODY_BEARER,
                Refusal::Bearer,
            ),
            ("no key", vec![], BODY_MISSING, Refusal::Missing),
            (
                "no scheme",
                vec![("authorization", wrong.as_bytes())],
                BODY_INVALID,
                Refusal::Invalid,
            ),
        ];
        for (name, lines, body, refusal) in rows {
            assert_eq!(refusal.body(), body, "{name}");
            for path in [ONE, BULK, COLLECT] {
                let response = match relay.app.clone().oneshot(post(path, &lines)).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                };
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{name} {path}");
                for (header, value) in [
                    (header::CONTENT_TYPE, "application/json"),
                    (header::CACHE_CONTROL, "private, no-store"),
                    (header::VARY, "Authorization, X-API-Key, Origin"),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ] {
                    assert_eq!(response.headers()[header], value, "{name} {path}");
                }
                let sent = response.into_body().collect().await.expect("body");
                assert_eq!(sent.to_bytes(), body.as_bytes(), "{name} {path}");
            }
        }
    }

    /// The early refusal covers the evaluation routes and nothing else.
    #[tokio::test]
    async fn what_is_no_evaluation_route_is_not_refused() {
        let relay = relay();
        let wrong = decoded(WRONG);
        for (method, path) in [
            ("POST", "/ofrep/v1/evaluate/flags/"),
            ("POST", "/ofrep/v1/evaluate/flags/a/b"),
            ("POST", "/ofrep/v1/evaluate"),
            ("GET", BULK),
            ("GET", ONE),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("x-api-key", &wrong)
                .body(Body::empty())
                .expect("request");
            let (status, _) = answer(&relay.app, request).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        }
    }

    #[tokio::test]
    async fn the_body_of_a_refused_request_is_never_asked_for() {
        let relay = relay();
        for path in [ONE, BULK, COLLECT] {
            let asked = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&asked);
            let body = Body::from_stream(futures_util::stream::poll_fn(move |_| {
                seen.store(true, Ordering::SeqCst);
                std::task::Poll::Ready(None::<Result<Bytes, std::io::Error>>)
            }));
            let request = Request::post(path)
                .header("x-api-key", decoded(WRONG))
                .body(body)
                .expect("request");
            let (status, _) = answer(&relay.app, request).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
            assert!(!asked.load(Ordering::SeqCst), "{path}");
        }
    }

    async fn listening(
        app: MainService<Router>,
    ) -> (std::net::SocketAddr, JoinHandle<std::io::Result<()>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let limits = ListenLimits::api(true, std::time::Duration::ZERO);
        let server = tokio::spawn(serve_any(
            listener,
            app,
            None,
            limits,
            std::future::pending::<()>(),
        ));
        (address, server)
    }

    /// End the server of a row: it was still serving, so it did not end or panic on its own.
    async fn stop(server: JoinHandle<std::io::Result<()>>) {
        server.abort();
        assert!(server.await.is_err_and(|end| end.is_cancelled()));
    }

    /// HTTP/1.1: the client has sent its head and none of its body. It reads the 401, no `100 Continue` before it, and
    /// the connection ends.
    #[tokio::test]
    async fn http1_answers_before_the_body_and_closes() {
        let (address, server) = listening(relay().app).await;
        let wrong = decoded(WRONG);
        for (name, expect) in [("plain", ""), ("expect", "Expect: 100-continue\r\n")] {
            let mut stream = TcpStream::connect(address).await.expect("connect");
            let head = format!(
                "POST {ONE} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {wrong}\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\n{expect}\r\n"
            );
            stream.write_all(head.as_bytes()).await.expect("head");
            let mut seen = Vec::new();
            stream.read_to_end(&mut seen).await.expect("answer");
            let seen = String::from_utf8_lossy(&seen);
            assert!(seen.starts_with("HTTP/1.1 401 "), "{name}: {seen}");
            assert!(seen.contains("\r\nconnection: close\r\n"), "{name}: {seen}");
            assert!(seen.ends_with(BODY_KEY), "{name}: {seen}");
        }
        stop(server).await;
    }

    /// A body that does not arrive within the read limit gets the answer semaphore gives it, then the connection ends.
    /// The clock is paused: the limit is crossed by waiting for the answer.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_is_late_gets_the_answer_of_semaphore() {
        let (address, server) = listening(relay().app).await;
        let key = decoded(KEY);
        let common = r#""errorCode":"INVALID_CONTEXT","errorDetails":"code=400, message=Bad Request","reason":"ERROR""#;
        for (path, status, body) in [
            (ONE, 400, format!("{{{common},\"key\":\"gated\"}}\n")),
            (BULK, 400, format!("{{{common}}}\n")),
            (
                COLLECT,
                408,
                "{\"message\":\"Request Timeout\"}\n".to_owned(),
            ),
        ] {
            for framing in [
                "Content-Length: 40\r\n\r\n{\"con",
                "Transfer-Encoding: chunked\r\n\r\n5\r\n{\"con\r\n",
            ] {
                let mut stream = TcpStream::connect(address).await.expect("connect");
                let request = format!(
                    "POST {path} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {key}\r\nContent-Type: application/json\r\n{framing}"
                );
                stream.write_all(request.as_bytes()).await.expect("request");
                let mut seen = Vec::new();
                stream.read_to_end(&mut seen).await.expect("answer");
                let seen = String::from_utf8_lossy(&seen);
                assert!(
                    seen.starts_with(&format!("HTTP/1.1 {status} ")),
                    "{path} {framing:?}: {seen}"
                );
                for header in [
                    "connection: close",
                    "content-type: application/json",
                    "cache-control: private, no-store",
                ] {
                    assert!(
                        seen.contains(&format!("\r\n{header}\r\n")),
                        "{path} {framing:?}: {seen}"
                    );
                }
                assert!(seen.ends_with(&body), "{path} {framing:?}: {seen}");
            }
        }
        stop(server).await;
    }

    /// HTTP/2: the answer comes while the request stream is open with no data, and the connection serves the next
    /// request.
    #[tokio::test]
    async fn http2_answers_before_the_data_and_keeps_the_connection() {
        let (address, server) = listening(relay().app).await;
        let stream = TcpStream::connect(address).await.expect("connect");
        let (mut client, connection) = h2::client::handshake(stream).await.expect("handshake");
        let connection = tokio::spawn(connection);
        for round in 0..2 {
            let request = axum::http::Request::post(format!("http://relay{ONE}"))
                .header("x-api-key", decoded(WRONG))
                .header(header::CONTENT_LENGTH, "1000000")
                .body(())
                .expect("request");
            let mut ready = client.ready().await.expect("ready");
            let (response, _data) = ready.send_request(request, false).expect("send");
            let response = response.await.expect("response");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{round}");
            client = ready;
        }
        connection.abort();
        assert!(connection.await.is_err_and(|end| end.is_cancelled()));
        stop(server).await;
    }

    /// A flood of refusals writes nothing above debug: one access log line each at that level, without the key (Go
    /// `requestLevel`).
    #[tokio::test]
    async fn refusals_write_debug_access_lines_only() {
        let logs = capture_all_logs();
        let relay = relay();
        let wrong = decoded(WRONG);
        for _ in 0..50 {
            for path in [ONE, BULK, COLLECT] {
                let (status, _) =
                    answer(&relay.app, post(path, &[("x-api-key", wrong.as_bytes())])).await;
                assert_eq!(status, StatusCode::UNAUTHORIZED);
            }
        }
        let text = logs.text();
        assert_eq!(
            (
                text.lines().count(),
                logs.lines_with("DEBUG semaffore_http::access: ")
            ),
            (150, 150)
        );
        assert!(!text.contains(&wrong));
    }

    /// One flag set with a key of its own and a key that the admin keys may hold too.
    fn guarded(admin: &[&str]) -> (MainService<Router>, Arc<Registry>) {
        let flags = semaffore_testhelpers::flags(
            "gated:\n  variations: {on: true}\n  defaultRule: {variation: on}\n",
        )
        .expect("flags")
        .0;
        let queries = Queries::for_flags(flags.values());
        let set = semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            [PLAIN, SHARED].map(|k| ApiKey::from(decoded(k))).to_vec(),
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        );
        let status = Arc::new(Status::new());
        let registry = Arc::new(Registry::guarded(
            admin.iter().map(|k| ApiKey::from(decoded(k))).collect(),
            Arc::clone(&status),
        ));
        registry.store(Snapshot::new(vec![set]));
        let app = router(AppState {
            registry: Arc::clone(&registry),
            status,
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings {
                in_process: Some(Arc::new(InProcess::default())),
                ..Settings::default()
            }),
        });
        (app, registry)
    }

    /// semaphore `deriveRouting` and `userKeyAuth`: on a client route an admin key gets the answer of an unknown key,
    /// also when a flag set defines it too; a reload of the admin keys moves what is refused.
    #[tokio::test]
    async fn an_admin_key_is_answered_as_an_unknown_key() {
        struct Case {
            name: &'static str,
            key: String,
            want: StatusCode,
        }
        let case = |name, key, want| Case { name, key, want };
        let (ok, no) = (StatusCode::OK, StatusCode::UNAUTHORIZED);
        let (plain, admin, shared) = (decoded(PLAIN), decoded(ADMIN), decoded(SHARED));
        let (app, registry) = guarded(&[ADMIN, SHARED]);
        let rounds: [(&[&str], Vec<Case>); 3] = [
            (
                &[ADMIN, SHARED],
                vec![
                    case("flag set key", plain.clone(), ok),
                    case("admin key", admin.clone(), no),
                    case("admin and flag set key", shared.clone(), no),
                    case("same length", decoded(OTHER), no),
                    case("one byte short", admin.chars().skip(1).collect(), no),
                    case("one byte long", format!("{admin}x"), no),
                    case("flag set key, cut", plain.chars().skip(1).collect(), no),
                    case("longer than any key", plain.repeat(2), no),
                ],
            ),
            (
                &[],
                vec![
                    case("no admin keys: flag set key", plain.clone(), ok),
                    case("no admin keys: shared key", shared.clone(), ok),
                    case("no admin keys: former admin key", admin.clone(), no),
                ],
            ),
            (
                &[PLAIN],
                vec![
                    case("new admin key: flag set key", plain.clone(), no),
                    case("new admin key: shared key", shared.clone(), ok),
                ],
            ),
        ];
        for (held, cases) in rounds {
            registry.set_admin_keys(held.iter().map(|k| ApiKey::from(decoded(k))).collect());
            for Case { name, key, want } in cases {
                let request = post(ONE, &[("x-api-key", key.as_bytes())]);
                let (status, body) = answer(&app, request).await;
                assert_eq!(status, want, "{name}");
                if want == no {
                    assert_eq!(body, BODY_KEY, "{name}");
                }
            }
        }
    }

    /// The accepted key reaches both doubles, so their silence under refusals says something.
    #[tokio::test]
    async fn the_accepted_key_reaches_the_store_and_the_ledger() {
        let relay = relay();
        let key = decoded(KEY);
        let (status, _) = answer(&relay.app, post(ONE, &[("x-api-key", key.as_bytes())])).await;
        assert_eq!(status, StatusCode::OK);
        assert!(relay.store.calls() > 0);
        assert_eq!(relay.ledger.drain().len(), 1);
    }

    /// Every route the router serves, without a key and with a wrong one: a 401, or an answer that holds no flag and
    /// reaches neither the segment store nor the ledger. The routes are the list the router is built from.
    #[tokio::test]
    async fn no_route_of_the_main_port_gives_a_flag_without_a_key() {
        let relay = relay();
        let wrong = decoded(WRONG);
        for route in MainRoute::ALL {
            let path = route.path().replace("{flagKey}", "gated");
            for method in ["GET", "POST", "PUT", "DELETE", "HEAD", "PATCH"] {
                for credential in [None, Some(wrong.as_str())] {
                    let mut request = Request::builder().method(method).uri(&path);
                    if let Some(key) = credential {
                        request = request.header("x-api-key", key);
                    }
                    let request = request.body(Body::from(CONTEXT)).expect("request");
                    let (status, body) = answer(&relay.app, request).await;
                    assert!(
                        status == StatusCode::UNAUTHORIZED || !body.contains("gated"),
                        "{method} {path}: {status} {body}"
                    );
                }
            }
        }
        assert_eq!(relay.store.calls(), 0);
        assert_eq!(relay.ledger.drain().len(), 0);
    }

    /// A handler that is reached without the main service around it checks the key itself.
    #[tokio::test]
    async fn a_handler_on_its_own_refuses_too() {
        let relay = relay();
        let wrong = decoded(WRONG);
        let lines: [(&str, &[u8]); 1] = [("x-api-key", wrong.as_bytes())];
        let one = evaluate_one(State(relay.state.clone()), None, post(ONE, &lines)).await;
        let bulk = evaluate_bulk(
            State(relay.state.clone()),
            Uri::from_static(BULK),
            None,
            post(BULK, &lines),
        )
        .await;
        assert_eq!(one.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(bulk.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(relay.store.calls(), 0);
    }

    /// The key of an accepted request is looked up once, in one snapshot: a reload that lands after the check and
    /// before the handler runs does not change the answer of this request, and the next request sees it.
    #[tokio::test]
    async fn an_accepted_request_is_answered_from_the_snapshot_that_accepted_it() {
        let key = decoded(KEY);
        let lines: [(&str, &[u8]); 1] = [("x-api-key", key.as_bytes())];
        for path in [ONE, BULK] {
            let relay = relay();
            let pending = relay.app.clone().call(post(path, &lines));
            relay.state.registry.store(Snapshot::new(Vec::new()));
            let response = match pending.await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let body = response.into_body().collect().await.expect("body");
            assert!(
                String::from_utf8_lossy(&body.to_bytes()).contains("gated"),
                "{path}"
            );
            let (status, _) = answer(&relay.app, post(path, &lines)).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        }
    }

    /// Any credential line: bytes a header may carry, the text of the key among them in places where it is no key.
    fn line() -> impl Strategy<Value = (&'static str, Vec<u8>)> {
        let value = prop_oneof![
            proptest::collection::vec(prop_oneof![Just(b'\t'), 0x20_u8..0x7F, 0x80_u8..], 0..80),
            "(Bearer |bearer |Basic |Bearer  | )".prop_map(|scheme| {
                let mut line = scheme.into_bytes();
                line.extend(decoded(WRONG).into_bytes());
                line
            }),
            Just(
                decoded(KEY)
                    .chars()
                    .skip(1)
                    .collect::<String>()
                    .into_bytes()
            ),
            Just(format!("{}x", decoded(KEY)).into_bytes()),
            Just(format!("Bearer  {}", decoded(KEY)).into_bytes()),
        ];
        (prop_oneof![Just("x-api-key"), Just("authorization")], value)
    }

    proptest! {
        /// No request without the key reaches evaluation, the segment store or the usage ledger.
        #[test]
        fn a_refused_request_reaches_nothing(
            lines in proptest::collection::vec(line(), 0..4),
            path in prop_oneof![Just(ONE), Just(BULK), Just("/ofrep/v1/evaluate/flags/%2F%ff")],
        ) {
            let lines: Vec<(&str, &[u8])> =
                lines.iter().map(|(name, value)| (*name, value.as_slice())).collect();
            let relay = relay();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            let (status, body) = runtime.block_on(answer(&relay.app, post(path, &lines)));
            prop_assert_eq!(status, StatusCode::UNAUTHORIZED);
            prop_assert!(
                [BODY_KEY, BODY_BEARER, BODY_MISSING, BODY_INVALID].contains(&body.as_str())
            );
            prop_assert_eq!(relay.store.calls(), 0);
            prop_assert_eq!(relay.ledger.drain().len(), 0);
        }
    }
}
