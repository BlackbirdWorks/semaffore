//! The check of a stream route ahead of the router: the key (rows of semaphore `stream_authorizer_test.go` and
//! `TestQueryValue_SameAsURLQuery`), then the cap (`stream_limiter_test.go`). The routes are the ones of the test: the
//! relay has none yet.

#[cfg(test)]
mod rows {
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::{Body, HttpBody};
    use axum::extract::{ConnectInfo, Request};
    use axum::http::{StatusCode, header};
    use axum::response::Response;
    use axum::routing::get;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use http_body_util::BodyExt;
    use semaffore_config::ApiKey;
    use semaffore_core::state::{Registry, Snapshot, Status};
    use semaffore_core::trace::{
        Attr, Component, ServerStart, Span, SpanEnd, SpanKind, Trace, Tracer,
    };
    use semaffore_eval::Queries;
    use semaffore_http::server::{AppState, MainService, Settings, ops_router};
    use semaffore_http::streams::{OpenStream, StreamGate, query_value};
    use semaffore_http::traced::Traced;
    use semaffore_stream::limiter::{Caps, Limiter, Slot, Transport};
    use semaffore_testhelpers::{FixedClock, ManualTicker, capture_all_logs};
    use tower::ServiceExt;

    const KEY: &str = "c3RyZWFtLWtleQ==";
    const OTHER_KEY: &str = "b3RoZXItc3RyZWFt";
    const WRONG: &str = "c3RyZWFtLW5vcGU=";
    const BASIC: &str = "Y2FsbGVyOnByb3h5";
    const EVENTS: &str = "/test/events";
    const SOCKET: &str = "/test/socket";
    const REFUSED: &str = "{\"message\":\"Unauthorized\"}\n";

    fn decoded(key: &str) -> String {
        String::from_utf8(STANDARD.decode(key).expect("base64")).expect("text")
    }

    /// One flag set for each key, and a public one when asked for.
    fn state(public: bool) -> AppState {
        let mut keys = vec![
            ("first", vec![ApiKey::from(decoded(KEY))]),
            ("second", vec![ApiKey::from(decoded(OTHER_KEY))]),
        ];
        if public {
            keys.push(("open", Vec::new()));
        }
        let sets = keys
            .into_iter()
            .map(|(name, keys)| {
                let flags = semaffore_testhelpers::flags(
                    "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
                )
                .expect("flags")
                .0;
                let queries = Queries::for_flags(flags.values());
                semaffore_testhelpers::flag_set(
                    name.to_owned(),
                    keys,
                    (flags, queries),
                    "v".to_owned(),
                    Arc::default(),
                )
            })
            .collect();
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(sets));
        AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings::default()),
        }
    }

    fn limiter(max: u64) -> Arc<Limiter> {
        let caps = Caps {
            max: Some(max),
            per_key: Some(2),
            anonymous: Some(1),
            reconnect_min: std::time::Duration::from_secs(3),
            reconnect_max: std::time::Duration::from_secs(3),
        };
        Arc::new(Limiter::new(
            caps,
            Arc::new(ManualTicker::default()),
            Box::new(|| 0.0),
        ))
    }

    /// The slot of a stream, held by its body.
    struct Held(#[expect(dead_code, reason = "held for its drop")] Arc<Slot>);

    /// Opens a stream that never writes: the body holds the slot, and names the flag set in a header.
    async fn open(request: Request) -> Response {
        let stream = request.extensions().get::<OpenStream>().expect("admitted");
        let held = Held(stream.slot());
        let name = stream.flag_set_name().to_owned();
        assert!(
            !request.headers().contains_key("x-panic"),
            "a handler that panics"
        );
        let body = futures_util::stream::unfold(held, |held| async move {
            std::future::pending::<()>().await;
            Some((Ok::<_, std::convert::Infallible>("never"), held))
        });
        Response::builder()
            .header("x-flag-set", name)
            .body(Body::from_stream(body))
            .expect("response")
    }

    fn service(state: &AppState, limiter: &Arc<Limiter>, debug: bool) -> MainService<Router> {
        let gate = StreamGate::new(
            vec![(EVENTS, Transport::Sse), (SOCKET, Transport::WebSocket)],
            Arc::clone(limiter),
        )
        .with_debug(debug);
        let routes = Router::new()
            .route(EVENTS, get(open))
            .route(SOCKET, get(open))
            .route("/other", get(|| async { "other" }));
        MainService::keyed(routes, state).with_streams(state, gate)
    }

    fn request(target: &str, lines: &[(&str, String)]) -> Request {
        let mut builder = Request::get(target);
        for (name, value) in lines {
            builder = builder.header(*name, value);
        }
        builder.body(Body::empty()).expect("request")
    }

    async fn call(app: &MainService<Router>, request: Request) -> Response {
        match app.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }

    async fn text(response: Response) -> String {
        let body = response.into_body().collect().await.expect("body");
        String::from_utf8(body.to_bytes().to_vec()).expect("text")
    }

    #[tokio::test]
    #[expect(clippy::too_many_lines, reason = "one table of rows")]
    async fn the_key_of_a_stream_comes_from_a_header_or_the_query() {
        struct Case {
            name: &'static str,
            public: bool,
            debug: bool,
            query: String,
            lines: Vec<(&'static str, String)>,
            /// The flag set, or the body of the 401.
            want: Result<&'static str, &'static str>,
        }
        let row = |name, query: &str, lines: Vec<(&'static str, String)>, want| Case {
            name,
            public: false,
            debug: false,
            query: query.to_owned(),
            lines,
            want,
        };
        let valid = format!("?apiKey={}", decoded(KEY));
        let wrong = format!("?apiKey={}", decoded(WRONG));
        let bearer = |key| ("authorization", format!("Bearer {}", decoded(key)));
        let cases = [
            row("a key in the query", &valid, vec![], Ok("first")),
            row(
                "an escaped key in the query",
                &format!("?x=1&api%4Bey={}", decoded(OTHER_KEY).replace('-', "%2D")),
                vec![],
                Ok("second"),
            ),
            row(
                "the first apiKey wins",
                &format!("{wrong}&apiKey={}", decoded(KEY)),
                vec![],
                Err(REFUSED),
            ),
            row(
                "a 60 KiB apiKey",
                &format!("?apiKey={}", "k".repeat(60 << 10)),
                vec![],
                Err(REFUSED),
            ),
            row("no apiKey", "?other=1", vec![], Err(REFUSED)),
            row(
                "an empty apiKey is no key",
                "?apiKey=",
                vec![],
                Err(REFUSED),
            ),
            Case {
                public: true,
                ..row("no key gets the public set", "", vec![], Ok("@public"))
            },
            Case {
                public: true,
                ..row(
                    "a wrong key does not get the public set",
                    &wrong,
                    vec![],
                    Err(REFUSED),
                )
            },
            Case {
                debug: true,
                ..row(
                    "a wrong key at debug level",
                    &wrong,
                    vec![],
                    Err("{\"message\":\"Unauthorized\",\"error\":\"Unauthorized\"}\n"),
                )
            },
            row(
                "X-API-Key and no key in the URL",
                "",
                vec![("x-api-key", decoded(KEY))],
                Ok("first"),
            ),
            row("a bearer token", "", vec![bearer(KEY)], Ok("first")),
            row(
                "a wrong bearer token has the one body of the streams",
                "",
                vec![bearer(WRONG)],
                Err(REFUSED),
            ),
            row(
                "the header wins over a valid key in the query",
                &valid,
                vec![("x-api-key", decoded(WRONG))],
                Err(REFUSED),
            ),
            row(
                "a malformed X-API-Key falls back to the query",
                &valid,
                vec![("x-api-key", format!("{}\tx", "x".repeat(64)))],
                Ok("first"),
            ),
            row(
                "an Authorization that is no bearer token is ignored",
                &valid,
                vec![("authorization", format!("Basic {BASIC}"))],
                Ok("first"),
            ),
        ];
        for case in cases {
            let (state, limiter) = (state(case.public), limiter(10));
            let app = service(&state, &limiter, case.debug);
            let response = call(
                &app,
                request(&format!("{EVENTS}{}", case.query), &case.lines),
            )
            .await;
            match case.want {
                Ok(set) => {
                    assert_eq!(response.status(), StatusCode::OK, "{}", case.name);
                    assert_eq!(response.headers()["x-flag-set"], set, "{}", case.name);
                    assert_eq!(limiter.open(), 1, "{}", case.name);
                }
                Err(body) => {
                    assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{}", case.name);
                    assert_eq!(text(response).await, body, "{}", case.name);
                    assert_eq!(limiter.stats().peak, 0, "{}: no slot", case.name);
                }
            }
        }
    }

    #[test]
    fn the_query_value_is_the_one_of_url_parse_query() {
        const LIMIT: usize = 10_000;
        let pad = |count: usize| "&x=1".repeat(count);
        let cases: Vec<(&str, String, Option<&[u8]>)> = vec![
            (
                "limit minus one",
                format!("apiKey=k{}", pad(LIMIT - 2)),
                Some(b"k"),
            ),
            (
                "the limit",
                format!("apiKey=k{}", pad(LIMIT - 1)),
                Some(b"k"),
            ),
            ("limit plus one", format!("apiKey=k{}", pad(LIMIT)), None),
            (
                "key after the limit",
                format!("{}&apiKey=k", pad(LIMIT)),
                None,
            ),
            ("huge query", format!("apiKey=k{}", pad(200_000)), None),
            (
                "empty pairs",
                format!("apiKey=k{}", "&".repeat(LIMIT + 5)),
                None,
            ),
            (
                "bad escape in another value",
                "x=%zz&apiKey=k".into(),
                Some(b"k"),
            ),
            (
                "bad escape in another name",
                "%zz=1&apiKey=k&y=2".into(),
                Some(b"k"),
            ),
            ("bad escape in the value", "apiKey=%zz".into(), None),
            (
                "a good one after a bad one",
                "apiKey=%zz&apiKey=k".into(),
                Some(b"k"),
            ),
            (
                "semicolon before the key",
                "a=1;b=2&apiKey=k".into(),
                Some(b"k"),
            ),
            ("semicolon in the pair", "apiKey=k;x=1".into(), None),
            (
                "semicolon in the pair after",
                "apiKey=k&b=1;c=2".into(),
                Some(b"k"),
            ),
            ("escaped semicolon", "apiKey=a%3Bb".into(), Some(b"a;b")),
            (
                "escapes and a plus",
                "apiKey=a%20b+c".into(),
                Some(b"a b c"),
            ),
            ("escaped name", "api%4Bey=k".into(), Some(b"k")),
            ("the name in another case", "apikey=k".into(), None),
            (
                "the first value, empty",
                "apiKey=&apiKey=k".into(),
                Some(b""),
            ),
            ("no equals sign", "apiKey".into(), Some(b"")),
            ("two equals signs", "apiKey==".into(), Some(b"=")),
            ("a cut escape", "apiKey=%4".into(), None),
            (
                "bytes that are no text",
                "apiKey=%00%ff".into(),
                Some(b"\x00\xff"),
            ),
            ("nothing", String::new(), None),
        ];
        for (name, query, want) in cases {
            assert_eq!(query_value(&query, "apiKey").as_deref(), want, "{name}");
        }
        // the name in the query is decoded before it is compared, as `url.ParseQuery` does
        let asked = [
            ("a plus is a space", "a+b=1", "a+b", None),
            ("the decoded name", "a+b=1", "a b", Some(&b"1"[..])),
            ("a name that does not parse", "%zz=1", "%zz", None),
        ];
        for (case, query, name, want) in asked {
            assert_eq!(query_value(query, name).as_deref(), want, "{case}");
        }
    }

    #[tokio::test]
    async fn a_stream_without_a_slot_is_told_to_come_back() {
        const SHARE: &str =
            "{\"message\":\"Too many open streams for this caller, retry later\"}\n";
        const CAP: &str = "{\"message\":\"Too many open streams, retry later\"}\n";
        const DRAINING: &str = "{\"message\":\"Shutting down, retry later\"}\n";
        struct Case {
            name: &'static str,
            max: u64,
            /// The keys of the open streams, empty for no key.
            open: Vec<&'static str>,
            draining: bool,
            key: &'static str,
            want: &'static str,
        }
        let cases = [
            Case {
                name: "the cap",
                max: 1,
                open: vec![OTHER_KEY],
                draining: false,
                key: KEY,
                want: CAP,
            },
            Case {
                name: "the share of a key, over both transports",
                max: 10,
                open: vec![KEY, KEY],
                draining: false,
                key: KEY,
                want: SHARE,
            },
            Case {
                name: "the share of the callers without a key",
                max: 10,
                open: vec![""],
                draining: false,
                key: "",
                want: SHARE,
            },
            Case {
                name: "the shutdown",
                max: 10,
                open: vec![],
                draining: true,
                key: KEY,
                want: DRAINING,
            },
        ];
        for case in cases {
            let (state, limiter) = (state(true), limiter(case.max));
            let app = service(&state, &limiter, false);
            let ask = |at: usize, key: &str| {
                let path = [EVENTS, SOCKET][at % 2];
                request(&format!("{path}?apiKey={}", decoded(key)), &[])
            };
            let mut held = Vec::new();
            for (at, key) in case.open.iter().enumerate() {
                let response = call(&app, ask(at, key)).await;
                assert_eq!(response.status(), StatusCode::OK, "{}", case.name);
                held.push(response);
            }
            if case.draining {
                limiter.end_all();
            }
            let response = call(&app, ask(0, case.key)).await;
            assert_eq!(
                response.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{}",
                case.name
            );
            let headers = response.headers();
            assert_eq!(headers[header::RETRY_AFTER], "3", "{}", case.name);
            assert_eq!(headers[header::CACHE_CONTROL], "no-store", "{}", case.name);
            assert_eq!(
                headers[header::CONTENT_TYPE],
                "application/json",
                "{}",
                case.name
            );
            assert_eq!(text(response).await, case.want, "{}", case.name);
            // a stream that ends leaves its place to the next one
            drop(held);
            assert_eq!(limiter.open(), 0, "{}", case.name);
        }
    }

    #[tokio::test]
    async fn the_slot_is_given_back_when_the_handler_panics_or_the_route_does_not_take_it() {
        let (state, limiter) = (state(false), limiter(10));
        let app = service(&state, &limiter, false);
        let key = ("x-api-key", decoded(KEY));
        let response = call(
            &app,
            request(EVENTS, &[key.clone(), ("x-panic", "yes".to_owned())]),
        )
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!((limiter.stats().peak, limiter.open()), (1, 0));
        let mut post = request(EVENTS, &[key]);
        *post.method_mut() = axum::http::Method::POST;
        assert_ne!(call(&app, post).await.status(), StatusCode::OK);
        let other = call(&app, request("/other", &[])).await;
        assert_eq!(other.status(), StatusCode::OK, "no key for another route");
        assert_eq!(limiter.stats().peak, 1, "neither asked for a slot");
    }

    /// What the spans were told, in words.
    #[derive(Clone, Default)]
    struct Told(Arc<Mutex<String>>);

    impl Told {
        fn add(&self, text: &str) {
            let mut told = self.0.lock().expect("no panic");
            told.push_str(text);
            told.push('\n');
        }
    }

    impl Span for Told {
        fn finish(&mut self, end: SpanEnd) {
            self.add(&format!("{end:?}"));
        }
        fn trace(&self) -> Trace {
            Trace::off()
        }
        fn set(&mut self, key: &'static str, value: Attr) {
            self.add(&format!("{key} {value:?}"));
        }
        fn fail(&mut self, description: &str) {
            self.add(description);
        }
        fn ok(&mut self) {}
        fn record_exception(&mut self, exception_type: &str, message: &str) {
            self.add(&format!("{exception_type} {message}"));
        }
    }

    impl Tracer for Told {
        fn trusted_caller(&self) -> bool {
            false
        }
        fn skips(&self, _path: &str) -> bool {
            false
        }
        fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
            self.add(&format!("{start:?} {:?}", SpanKind::Internal));
            Box::new(self.clone())
        }
        fn background(&self, _component: Component, _operation: &str) -> Box<dyn Span> {
            Box::new(self.clone())
        }
    }

    /// The query holds the key: nothing of it is in a log line at any level, or in what a span is told.
    #[tokio::test]
    async fn the_query_is_in_no_log_line_and_no_span() {
        const MARKER: &str = "query-marker";
        let log = capture_all_logs();
        let told = Told::default();
        let (state, limiter) = (state(false), limiter(1));
        let app = Traced::new(service(&state, &limiter, true), Arc::new(told.clone()));
        let mut held = Vec::new();
        for (key, want) in [
            (KEY, StatusCode::OK),
            (KEY, StatusCode::SERVICE_UNAVAILABLE),
            (WRONG, StatusCode::UNAUTHORIZED),
        ] {
            let mut asked = request(&format!("{EVENTS}?apiKey={}&{MARKER}=1", decoded(key)), &[]);
            let peer = SocketAddr::from(([127, 0, 0, 1], 1));
            asked.extensions_mut().insert(ConnectInfo(peer));
            let response = match app.clone().oneshot(asked).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            assert_eq!(response.status(), want);
            held.push(response);
        }
        drop(held);
        let (log, told) = (log.text(), told.0.lock().expect("no panic").clone());
        assert!(log.contains("change streams refused"), "{log}");
        assert!(told.contains(EVENTS), "{told}");
        for secret in [decoded(KEY), decoded(WRONG), MARKER.to_owned()] {
            assert!(!log.contains(&secret), "in the log: {log}");
            assert!(!told.contains(&secret), "in a span: {told}");
        }
    }

    /// Many connects over the cap: every answer is a stream or a 503, and the counts agree with them.
    #[tokio::test]
    async fn many_connects_over_the_cap_get_the_cap_and_no_more() {
        const ASKS: u64 = 200;
        let caps = Caps {
            max: Some(7),
            ..Caps::default()
        };
        let limiter = Arc::new(Limiter::new(
            caps,
            Arc::new(ManualTicker::default()),
            Box::new(|| 0.0),
        ));
        let app = service(&state(false), &limiter, false);
        let mut asks = tokio::task::JoinSet::new();
        for at in 0..ASKS {
            let app = app.clone();
            let path = if at % 2 == 0 { EVENTS } else { SOCKET };
            asks.spawn(
                async move { call(&app, request(path, &[("x-api-key", decoded(KEY))])).await },
            );
        }
        let answers = asks.join_all().await;
        let open = answers
            .iter()
            .filter(|answer| answer.status() == StatusCode::OK)
            .count();
        assert_eq!(open, 7);
        assert!(answers.iter().all(|answer| {
            answer.status() == StatusCode::OK || answer.status() == StatusCode::SERVICE_UNAVAILABLE
        }));
        let stats = limiter.stats();
        assert_eq!(stats.peak, 7);
        assert_eq!(
            stats.refused.sse.cap + stats.refused.websocket.cap,
            ASKS - 7
        );
        assert!(answers.iter().all(|answer| !answer.body().is_end_stream()));
        drop(answers);
        assert_eq!(limiter.open(), 0);
    }

    #[tokio::test]
    async fn info_shows_the_streams_when_the_relay_serves_them() {
        let limiter = limiter(1);
        let _open = limiter
            .acquire(Transport::Sse, semaffore_stream::limiter::Caller::Anonymous)
            .expect("open");
        let refused = limiter.acquire(
            Transport::WebSocket,
            semaffore_stream::limiter::Caller::Anonymous,
        );
        assert_eq!(refused.err(), Some(semaffore_stream::limiter::Reason::Cap));
        let shown = serde_json::json!({
            "max": 1,
            "maxPerKey": 2,
            "maxAnonymous": 1,
            "staleEvents": 0,
            "startWriteErrors": 0,
            "sse": {
                "open": 1,
                "registered": 1,
                "refused": {"cap": 0, "draining": 0, "key_cap": 0, "anonymous_cap": 0},
            },
            "websocket": {
                "open": 0,
                "registered": 0,
                "refused": {"cap": 1, "draining": 0, "key_cap": 0, "anonymous_cap": 0},
            },
        });
        // one client of the hub, as a stream that has started to write is
        let hub = Arc::new(semaffore_stream::hub::Hub::default());
        let _client = hub.subscribe("a", false);
        for (name, streams, want) in [
            ("streams", Some(limiter), Some(&shown)),
            ("no streams", None, None),
        ] {
            let state = AppState {
                settings: Arc::new(Settings {
                    streams,
                    sse: Some(semaffore_http::sse::SseSettings {
                        hub: Arc::clone(&hub),
                        debug: false,
                    }),
                    ..Settings::default()
                }),
                ..state(false)
            };
            let response = ops_router(state)
                .oneshot(request("/info", &[]))
                .await
                .expect("answers");
            let body: serde_json::Value =
                serde_json::from_str(&text(response).await).expect("json");
            assert_eq!(body.get("streams"), want, "{name}");
        }
    }
}
