//! The refusal of a wrong or missing API key: its answer, and everything it must not reach (the body, the log, the
//! segment store, the usage ledger). The public surface is the router of the main port and its listener.

pub mod common;

#[cfg(test)]
mod rows {
    use crate::common::app_state;
    use semaffore_testhelpers::snapshot_of;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::common::{sample_uuid, sample_value};
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::{Request, State};
    use axum::http::{HeaderValue, StatusCode, Uri, header};
    use http_body_util::BodyExt;
    use proptest::prelude::{Just, Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest};
    use rstest::rstest;
    use semaffore_config::ApiKey;
    use semaffore_core::InProcess;
    use semaffore_core::{CallBound, ConnStates, SegmentSetup, Store};
    use semaffore_core::{Registry, SegmentsHandle, Status};
    use semaffore_eval::Queries;
    use semaffore_http::COLLECT;
    use semaffore_http::Refusal;
    use semaffore_http::{AppState, MainRoute, MainService, Settings, router};
    use semaffore_http::{ListenLimits, serve_any};
    use semaffore_http::{evaluate_bulk, evaluate_one};
    use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, capture_all_logs};
    use semaffore_usage::UsageLedger;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tower::{Service, ServiceExt};

    /// The key of the one flag set.
    const KEY: &str = "held";
    /// A key that no flag set has, of the same length.
    const WRONG: &str = "gone";
    /// A UUID-shaped flag set key.
    const PLAIN: &str = "plain";
    /// An admin key that no flag set has.
    const ADMIN: &str = "admin";
    /// A key that is a flag set key and, in the rows, an admin key.
    const SHARED: &str = "shared";
    /// A key of the same length that nothing holds.
    const OTHER: &str = "other";
    const ONE: &str = "/ofrep/v1/evaluate/flags/gated";
    const BULK: &str = "/ofrep/v1/evaluate/flags";
    const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7"}}"#;
    const BODY_KEY: &str = r#"{"message":"Unauthorized"}
"#;
    const SCHEME_ALONE: &str = "Bearer ";
    const BODY_BEARER: &str = r#"{"message":"authenticating the API key: code=401, message=invalid key"}
"#;
    const BODY_MISSING: &str = r#"{"message":"missing value in request header"}
"#;
    const BODY_INVALID: &str = r#"{"message":"invalid value in request header"}
"#;

    fn sample_of(name: &str) -> String {
        match name {
            PLAIN | ADMIN | SHARED | OTHER => sample_uuid(name),
            _ => sample_value(name),
        }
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
            .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
            .collect();
        let set = semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            vec![ApiKey::from(sample_of(KEY))],
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        )
        .with_segments(
            terms,
            Some(SegmentsHandle(Arc::new(setup.build(&document.segments)))),
        );
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![set]));
        let ledger = Arc::new(UsageLedger::new());
        let state = app_state(
            registry,
            Settings {
                usage: Some(Arc::clone(&ledger)),
                in_process: Some(Arc::new(InProcess::default())),
                ..Settings::default()
            },
        );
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

    /// What a client sends as its credential: nothing, or a header with the wrong key, after `Bearer ` or alone.
    fn credential(header: Option<(&'static str, &str)>) -> Vec<(&'static str, Vec<u8>)> {
        header
            .map(|(name, scheme)| (name, format!("{scheme}{}", sample_of(WRONG)).into_bytes()))
            .into_iter()
            .collect()
    }

    #[rstest]
    #[case::wrong_x_api_key(Some(("x-api-key", "")), BODY_KEY, Refusal::Key)]
    #[case::wrong_bearer(Some(("authorization", SCHEME_ALONE)), BODY_BEARER, Refusal::Bearer)]
    #[case::no_key(None, BODY_MISSING, Refusal::Missing)]
    #[case::no_scheme(Some(("authorization", "")), BODY_INVALID, Refusal::Invalid)]
    #[tokio::test]
    async fn the_refusals_are_the_bytes_of_semaphore(
        #[case] header: Option<(&'static str, &str)>,
        #[case] body: &str,
        #[case] refusal: Refusal,
        #[values(ONE, BULK, COLLECT)] path: &str,
    ) {
        assert_eq!(refusal.body(), body);
        let sent = credential(header);
        let lines: Vec<(&str, &[u8])> = sent.iter().map(|(n, v)| (*n, v.as_slice())).collect();
        let response = match relay().app.oneshot(post(path, &lines)).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        for (header, value) in [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "private, no-store"),
            (header::VARY, "Authorization, X-API-Key, Origin"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ] {
            assert_eq!(response.headers()[&header], value, "{header}");
        }
        let got = response.into_body().collect().await.expect("body");
        assert_eq!(got.to_bytes(), body.as_bytes());
    }

    /// The early refusal covers the evaluation routes and nothing else.
    #[rstest]
    #[case::a_slash_after_the_bulk_route("POST", "/ofrep/v1/evaluate/flags/")]
    #[case::a_segment_after_the_key("POST", "/ofrep/v1/evaluate/flags/a/b")]
    #[case::above_the_flags("POST", "/ofrep/v1/evaluate")]
    #[case::get_bulk("GET", BULK)]
    #[case::get_one("GET", ONE)]
    #[tokio::test]
    async fn what_is_no_evaluation_route_is_not_refused(#[case] method: &str, #[case] path: &str) {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("x-api-key", sample_of(WRONG))
            .body(Body::empty())
            .expect("request");
        let (status, _) = answer(&relay().app, request).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[rstest]
    #[case::one(ONE)]
    #[case::bulk(BULK)]
    #[case::collect(COLLECT)]
    #[tokio::test]
    async fn the_body_of_a_refused_request_is_never_asked_for(#[case] path: &str) {
        let asked = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&asked);
        let body = Body::from_stream(futures_util::stream::poll_fn(move |_| {
            seen.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(None::<Result<Bytes, std::io::Error>>)
        }));
        let request = Request::post(path)
            .header("x-api-key", sample_of(WRONG))
            .body(body)
            .expect("request");
        let (status, _) = answer(&relay().app, request).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(!asked.load(Ordering::SeqCst));
    }

    /// `form`: what `If-None-Match` holds, `TAG` for the tag of the served answer.
    #[rstest]
    #[case::wrong_key_tag(Some(WRONG), BULK, "TAG", BODY_KEY)]
    #[case::wrong_key_weak_tag(Some(WRONG), BULK, "W/TAG", BODY_KEY)]
    #[case::wrong_key_any_tag(Some(WRONG), BULK, "*", BODY_KEY)]
    #[case::wrong_key_one_flag(Some(WRONG), ONE, "*", BODY_KEY)]
    #[case::no_key_tag(None, BULK, "TAG", BODY_MISSING)]
    #[case::no_key_any_tag(None, BULK, "*", BODY_MISSING)]
    #[tokio::test]
    async fn a_tag_is_never_confirmed_without_an_accepted_key(
        #[case] key: Option<&str>,
        #[case] path: &str,
        #[case] form: &str,
        #[case] want: &str,
    ) {
        let relay = relay();
        let served = post(BULK, &[("x-api-key", sample_of(KEY).as_bytes())]);
        let Ok(served) = relay.app.clone().oneshot(served).await;
        let tag = served.headers().get(header::ETAG).expect("a tag");
        let held = form.replace("TAG", tag.to_str().expect("text"));
        let key = key.map(sample_of);
        let mut lines = vec![("if-none-match", held.as_bytes())];
        lines.extend(key.iter().map(|key| ("x-api-key", key.as_bytes())));
        let Ok(refused) = relay.app.clone().oneshot(post(path, &lines)).await;
        assert_eq!(
            (refused.status(), refused.headers().get(header::ETAG)),
            (StatusCode::UNAUTHORIZED, None)
        );
        let body = refused.into_body().collect().await.expect("body");
        assert_eq!(body.to_bytes(), want);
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

    /// What the server sent, to the end of the connection, after a client wrote `request`.
    async fn exchanged(address: std::net::SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(address).await.expect("connect");
        stream.write_all(request.as_bytes()).await.expect("request");
        let mut seen = Vec::new();
        stream.read_to_end(&mut seen).await.expect("answer");
        String::from_utf8_lossy(&seen).into_owned()
    }

    /// HTTP/1.1: the client has sent its head and none of its body. It reads the 401, no `100 Continue` before it, and
    /// the connection ends.
    #[rstest]
    #[case::plain("")]
    #[case::expect("Expect: 100-continue\r\n")]
    #[tokio::test]
    async fn http1_answers_before_the_body_and_closes(#[case] expect: &str) {
        let (address, server) = listening(relay().app).await;
        let wrong = sample_of(WRONG);
        let head = format!(
            "POST {ONE} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {wrong}\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\n{expect}\r\n"
        );
        let seen = exchanged(address, &head).await;
        assert!(seen.starts_with("HTTP/1.1 401 "), "{seen}");
        assert!(seen.contains("\r\nconnection: close\r\n"), "{seen}");
        assert!(seen.ends_with(BODY_KEY), "{seen}");
        stop(server).await;
    }

    const EVALUATION_ERROR: &str = r#""errorCode":"INVALID_CONTEXT","errorDetails":"code=400, message=Bad Request","reason":"ERROR""#;

    /// A body that does not arrive within the read limit gets the answer semaphore gives it, then the connection ends.
    /// The clock is paused: the limit is crossed by waiting for the answer.
    #[rstest]
    #[case::one(ONE, 400, format!("{{{EVALUATION_ERROR},\"key\":\"gated\"}}\n"))]
    #[case::bulk(BULK, 400, format!("{{{EVALUATION_ERROR}}}\n"))]
    #[case::collect(COLLECT, 408, "{\"message\":\"Request Timeout\"}\n".to_owned())]
    #[tokio::test(start_paused = true)]
    async fn a_body_that_is_late_gets_the_answer_of_semaphore(
        #[case] path: &str,
        #[case] status: u16,
        #[case] body: String,
        #[values(
            "Content-Length: 40\r\n\r\n{\"con",
            "Transfer-Encoding: chunked\r\n\r\n5\r\n{\"con\r\n"
        )]
        framing: &str,
    ) {
        let (address, server) = listening(relay().app).await;
        let key = sample_of(KEY);
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {key}\r\nContent-Type: application/json\r\n{framing}"
        );
        let seen = exchanged(address, &request).await;
        assert!(
            seen.starts_with(&format!("HTTP/1.1 {status} ")),
            "{framing:?}: {seen}"
        );
        for header in [
            "connection: close",
            "content-type: application/json",
            "cache-control: private, no-store",
        ] {
            assert!(
                seen.contains(&format!("\r\n{header}\r\n")),
                "{framing:?}: {seen}"
            );
        }
        assert!(seen.ends_with(&body), "{framing:?}: {seen}");
        stop(server).await;
    }

    /// HTTP/2: the answer comes while the request stream is open with no data, and the connection serves the next
    /// request.
    #[rstest]
    #[tokio::test]
    async fn http2_answers_before_the_data_and_keeps_the_connection() {
        let (address, server) = listening(relay().app).await;
        let stream = TcpStream::connect(address).await.expect("connect");
        let (mut client, connection) = h2::client::handshake(stream).await.expect("handshake");
        let connection = tokio::spawn(connection);
        for round in 0..2 {
            let request = axum::http::Request::post(format!("http://relay{ONE}"))
                .header("x-api-key", sample_of(WRONG))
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
    #[rstest]
    #[tokio::test]
    async fn refusals_write_debug_access_lines_only() {
        let logs = capture_all_logs();
        let relay = relay();
        let wrong = sample_of(WRONG);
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
            [PLAIN, SHARED].map(|k| ApiKey::from(sample_of(k))).to_vec(),
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        );
        let status = Arc::new(Status::new());
        let registry = Arc::new(Registry::guarded(
            admin.iter().map(|k| ApiKey::from(sample_of(k))).collect(),
            Arc::clone(&status),
        ));
        registry.store(snapshot_of(vec![set]));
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

    fn text(key: &str) -> String {
        sample_of(key)
    }

    fn cut(key: &str) -> String {
        sample_of(key).chars().skip(1).collect()
    }

    /// The reloads of the admin keys, in order.
    const RELOADS: [&[&str]; 3] = [&[ADMIN, SHARED], &[], &[PLAIN]];

    /// semaphore `deriveRouting` and `userKeyAuth`: on a client route an admin key gets the answer of an unknown key,
    /// also when a flag set defines it too; a reload of the admin keys moves what is refused.
    #[rstest]
    #[case::flag_set_key(0, text(PLAIN), StatusCode::OK)]
    #[case::admin_key(0, text(ADMIN), StatusCode::UNAUTHORIZED)]
    #[case::admin_and_flag_set_key(0, text(SHARED), StatusCode::UNAUTHORIZED)]
    #[case::same_length(0, text(OTHER), StatusCode::UNAUTHORIZED)]
    #[case::one_byte_short(0, cut(ADMIN), StatusCode::UNAUTHORIZED)]
    #[case::one_byte_long(0, format!("{}x", text(ADMIN)), StatusCode::UNAUTHORIZED)]
    #[case::flag_set_key_cut(0, cut(PLAIN), StatusCode::UNAUTHORIZED)]
    #[case::longer_than_any_key(0, text(PLAIN).repeat(2), StatusCode::UNAUTHORIZED)]
    #[case::no_admin_keys_flag_set_key(1, text(PLAIN), StatusCode::OK)]
    #[case::no_admin_keys_shared_key(1, text(SHARED), StatusCode::OK)]
    #[case::no_admin_keys_former_admin_key(1, text(ADMIN), StatusCode::UNAUTHORIZED)]
    #[case::new_admin_key_flag_set_key(2, text(PLAIN), StatusCode::UNAUTHORIZED)]
    #[case::new_admin_key_shared_key(2, text(SHARED), StatusCode::OK)]
    #[tokio::test]
    async fn post_ofrep_v1_evaluate_flags_key_auth(
        #[case] round: usize,
        #[case] key: String,
        #[case] want: StatusCode,
    ) {
        // the rows of a round are asked after its reload and every reload before it
        let (app, registry) = guarded(&[ADMIN, SHARED]);
        for held in &RELOADS[..=round] {
            registry.set_admin_keys(held.iter().map(|k| ApiKey::from(sample_of(k))).collect());
        }
        let request = post(ONE, &[("x-api-key", key.as_bytes())]);
        let (status, body) = answer(&app, request).await;
        assert_eq!(status, want);
        if want == StatusCode::UNAUTHORIZED {
            assert_eq!(body, BODY_KEY);
        }
    }

    /// The accepted key reaches both doubles, so their silence under refusals says something.
    #[rstest]
    #[tokio::test]
    async fn the_accepted_key_reaches_the_store_and_the_ledger() {
        let relay = relay();
        let key = sample_of(KEY);
        let (status, _) = answer(&relay.app, post(ONE, &[("x-api-key", key.as_bytes())])).await;
        assert_eq!(status, StatusCode::OK);
        assert!(relay.store.calls() > 0);
        assert_eq!(relay.ledger.drain_at(i64::MAX).len(), 1);
    }

    /// Every route the router serves, without a key and with a wrong one: a 401, or an answer that holds no flag and
    /// reaches neither the segment store nor the ledger. The routes are the list the router is built from.
    #[rstest]
    #[tokio::test]
    async fn no_route_of_the_main_port_gives_a_flag_without_a_key(
        #[values("GET", "POST", "PUT", "DELETE", "HEAD", "PATCH")] method: &str,
        #[values(false, true)] with_wrong_key: bool,
    ) {
        let relay = relay();
        let wrong = sample_of(WRONG);
        for route in MainRoute::ALL {
            let path = route.path().replace("{flagKey}", "gated");
            let mut request = Request::builder().method(method).uri(&path);
            if with_wrong_key {
                request = request.header("x-api-key", &wrong);
            }
            let request = request.body(Body::from(CONTEXT)).expect("request");
            let (status, body) = answer(&relay.app, request).await;
            assert!(
                status == StatusCode::UNAUTHORIZED || !body.contains("gated"),
                "{method} {path}: {status} {body}"
            );
        }
        assert_eq!(relay.store.calls(), 0);
        assert_eq!(relay.ledger.drain_at(i64::MAX).len(), 0);
    }

    /// A handler that is reached without the main service around it checks the key itself.
    #[rstest]
    #[tokio::test]
    async fn a_handler_on_its_own_refuses_too() {
        let relay = relay();
        let wrong = sample_of(WRONG);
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

    mod evaluate_one {
        use super::{KEY, ONE, State, StatusCode, evaluate_one, post, relay, sample_of};
        use rstest::rstest;

        // `want`: the status, and the round trips to the segment store
        #[rstest]
        #[case::an_accepted_key(ONE, true, (StatusCode::OK, 1))]
        #[case::a_flag_that_the_set_does_not_hold("/ofrep/v1/evaluate/flags/absent", true, (StatusCode::NOT_FOUND, 0))]
        #[case::no_key(ONE, false, (StatusCode::UNAUTHORIZED, 0))]
        #[tokio::test]
        async fn direct(#[case] path: &str, #[case] keyed: bool, #[case] want: (StatusCode, u64)) {
            let relay = relay();
            let key = sample_of(KEY);
            let lines: &[(&str, &[u8])] = &[("x-api-key", key.as_bytes())];
            let lines = if keyed { lines } else { &[] };
            let got = evaluate_one(State(relay.state.clone()), None, post(path, lines)).await;
            assert_eq!((got.status(), relay.store.calls()), want);
        }
    }

    mod evaluate_bulk {
        use super::{BULK, KEY, State, StatusCode, Uri, evaluate_bulk, post, relay, sample_of};
        use rstest::rstest;

        // `want`: the status, and the round trips to the segment store
        #[rstest]
        #[case::an_accepted_key(true, (StatusCode::OK, 1))]
        #[case::no_key(false, (StatusCode::UNAUTHORIZED, 0))]
        #[tokio::test]
        async fn direct(#[case] keyed: bool, #[case] want: (StatusCode, u64)) {
            let relay = relay();
            let key = sample_of(KEY);
            let lines: &[(&str, &[u8])] = &[("x-api-key", key.as_bytes())];
            let lines = if keyed { lines } else { &[] };
            let request = post(BULK, lines);
            let got = evaluate_bulk(
                State(relay.state.clone()),
                Uri::from_static(BULK),
                None,
                request,
            )
            .await;
            assert_eq!((got.status(), relay.store.calls()), want);
        }
    }

    /// The key of an accepted request is looked up once, in one snapshot: a reload that lands after the check and
    /// before the handler runs does not change the answer of this request, and the next request sees it.
    #[rstest]
    #[case::one(ONE)]
    #[case::bulk(BULK)]
    #[tokio::test]
    async fn an_accepted_request_is_answered_from_the_snapshot_that_accepted_it(
        #[case] path: &str,
    ) {
        let key = sample_of(KEY);
        let lines: [(&str, &[u8]); 1] = [("x-api-key", key.as_bytes())];
        let relay = relay();
        let pending = relay.app.clone().call(post(path, &lines));
        relay.state.registry.store(snapshot_of(Vec::new()));
        let response = match pending.await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.expect("body");
        assert!(String::from_utf8_lossy(&body.to_bytes()).contains("gated"));
        let (status, _) = answer(&relay.app, post(path, &lines)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// Any credential line: bytes a header may carry, the text of the key among them in places where it is no key.
    fn line() -> impl Strategy<Value = (&'static str, Vec<u8>)> {
        let value = prop_oneof![
            proptest::collection::vec(prop_oneof![Just(b'\t'), 0x20_u8..0x7F, 0x80_u8..], 0..80),
            "(Bearer |bearer |Basic |Bearer  | )".prop_map(|scheme| {
                let mut line = scheme.into_bytes();
                line.extend(sample_of(WRONG).into_bytes());
                line
            }),
            Just(
                sample_of(KEY)
                    .chars()
                    .skip(1)
                    .collect::<String>()
                    .into_bytes()
            ),
            Just(format!("{}x", sample_of(KEY)).into_bytes()),
            Just(format!("Bearer  {}", sample_of(KEY)).into_bytes()),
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
                .enable_time()
                .build()
                .expect("runtime");
            let (status, body) = runtime.block_on(answer(&relay.app, post(path, &lines)));
            prop_assert_eq!(status, StatusCode::UNAUTHORIZED);
            prop_assert!(
                [BODY_KEY, BODY_BEARER, BODY_MISSING, BODY_INVALID].contains(&body.as_str())
            );
            prop_assert_eq!(relay.store.calls(), 0);
            prop_assert_eq!(relay.ledger.drain_at(i64::MAX).len(), 0);
        }
    }
}
