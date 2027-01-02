//! The check of a stream route ahead of the router: the key (rows of semaphore `stream_authorizer_test.go` and
//! `TestQueryValue_SameAsURLQuery`), then the cap (`stream_limiter_test.go`). The routes are the ones of the test: the
//! relay has none yet.

pub mod common;

#[cfg(test)]
mod rows {
    use crate::common::app_state;
    use parking_lot::Mutex;
    use semaffore_testhelpers::snapshot_of;
    use std::net::SocketAddr;
    use std::sync::Arc;

    use crate::common::sample_value;
    use axum::Router;
    use axum::body::{Body, HttpBody};
    use axum::extract::{ConnectInfo, Request};
    use axum::http::{StatusCode, header};
    use axum::response::Response;
    use axum::routing::get;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use http_body_util::BodyExt;
    use rstest::rstest;
    use semaffore_config::ApiKey;
    use semaffore_core::Registry;
    use semaffore_core::{Attr, Component, ServerStart, Span, SpanEnd, SpanKind, Trace, Tracer};
    use semaffore_eval::Queries;
    use semaffore_http::Traced;
    use semaffore_http::{AppState, MainService, Settings, ops_router};
    use semaffore_http::{OpenStream, StreamGate};
    use semaffore_stream::limiter::{Caps, Limiter, Transport};
    use semaffore_testhelpers::{ManualTicker, capture_all_logs};
    use tower::ServiceExt;

    const KEY: &str = "first";
    const OTHER_KEY: &str = "other";
    const WRONG: &str = "wrong";
    const BASIC: [&str; 2] = ["caller", "proxy"];
    const EVENTS: &str = "/test/events";
    const SOCKET: &str = "/test/socket";
    const REFUSED: &str = "{\"message\":\"Unauthorized\"}\n";

    /// One flag set for each key, and a public one when asked for.
    fn state(public: bool) -> AppState {
        let mut keys = vec![
            ("first", vec![ApiKey::from(sample_value(KEY))]),
            ("second", vec![ApiKey::from(sample_value(OTHER_KEY))]),
        ];
        if public {
            keys.push(("open", Vec::new()));
        }
        let sets = keys
            .into_iter()
            .map(|(name, keys)| {
                let flags =
                    semaffore_testhelpers::flags(semaffore_testhelpers::fixtures::SINGLE_FLAG)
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
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(sets));
        app_state(registry, Settings::default())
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

    /// Opens a stream that never writes: the body holds the slot, and names the flag set in a header.
    async fn open(request: Request) -> Response {
        let stream = request.extensions().get::<OpenStream>().expect("admitted");
        let slot = stream.slot();
        let name = stream.flag_set_name().to_owned();
        assert!(
            !request.headers().contains_key("x-panic"),
            "a handler that panics"
        );
        let body = futures_util::stream::unfold(slot, |slot| async move {
            std::future::pending::<()>().await;
            Some((Ok::<_, std::convert::Infallible>("never"), slot))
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

    #[derive(Debug, Clone, Copy)]
    enum Query {
        Text(&'static str),
        /// `?apiKey=` with the key of the first set, or with a wrong one.
        Valid,
        Wrong,
        EscapedOtherKey,
        WrongThenValid,
        /// An `apiKey` of 60 KiB.
        Long,
    }

    impl Query {
        fn text(self) -> String {
            let valid = format!("?apiKey={}", sample_value(KEY));
            let wrong = format!("?apiKey={}", sample_value(WRONG));
            match self {
                Self::Text(text) => text.to_owned(),
                Self::Valid => valid,
                Self::Wrong => wrong,
                Self::EscapedOtherKey => {
                    format!(
                        "?x=1&api%4Bey={}",
                        sample_value(OTHER_KEY).replace('-', "%2D")
                    )
                }
                Self::WrongThenValid => format!("{wrong}&apiKey={}", sample_value(KEY)),
                Self::Long => format!("?apiKey={}", "k".repeat(60 << 10)),
            }
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum Line {
        Key(&'static str),
        Bearer(&'static str),
        /// An `X-API-Key` with a tab in it.
        MalformedKey,
        /// An `Authorization` that is no bearer token.
        Basic,
    }

    impl Line {
        fn header(self) -> (&'static str, String) {
            match self {
                Self::Key(key) => ("x-api-key", sample_value(key)),
                Self::Bearer(key) => ("authorization", format!("Bearer {}", sample_value(key))),
                Self::MalformedKey => ("x-api-key", format!("{}\tx", "x".repeat(64))),
                Self::Basic => (
                    "authorization",
                    format!("Basic {}", STANDARD.encode(BASIC.join(":"))),
                ),
            }
        }
    }

    const DEBUG_REFUSED: &str = "{\"message\":\"Unauthorized\",\"error\":\"Unauthorized\"}\n";

    /// `want`: the flag set, or the body of the 401.
    #[rstest]
    #[case::a_key_in_the_query(false, false, Query::Valid, &[], Ok("first"))]
    #[case::an_escaped_key_in_the_query(false, false, Query::EscapedOtherKey, &[], Ok("second"))]
    #[case::the_first_apikey_wins(false, false, Query::WrongThenValid, &[], Err(REFUSED))]
    #[case::a_60_kib_apikey(false, false, Query::Long, &[], Err(REFUSED))]
    #[case::no_apikey(false, false, Query::Text("?other=1"), &[], Err(REFUSED))]
    #[case::an_empty_apikey_is_no_key(false, false, Query::Text("?apiKey="), &[], Err(REFUSED))]
    #[case::no_key_gets_the_public_set(true, false, Query::Text(""), &[], Ok("@public"))]
    #[case::a_wrong_key_does_not_get_the_public_set(true, false, Query::Wrong, &[], Err(REFUSED))]
    #[case::a_wrong_key_at_debug_level(false, true, Query::Wrong, &[], Err(DEBUG_REFUSED))]
    #[case::x_api_key_and_no_key_in_the_url(false, false, Query::Text(""), &[Line::Key(KEY)], Ok("first"))]
    #[case::a_bearer_token(false, false, Query::Text(""), &[Line::Bearer(KEY)], Ok("first"))]
    #[case::a_wrong_bearer_token_has_the_one_body_of_the_streams(false, false, Query::Text(""), &[Line::Bearer(WRONG)], Err(REFUSED))]
    #[case::the_header_wins_over_a_valid_key_in_the_query(false, false, Query::Valid, &[Line::Key(WRONG)], Err(REFUSED))]
    #[case::a_malformed_x_api_key_falls_back_to_the_query(false, false, Query::Valid, &[Line::MalformedKey], Ok("first"))]
    #[case::an_authorization_that_is_no_bearer_token_is_ignored(false, false, Query::Valid, &[Line::Basic], Ok("first"))]
    #[tokio::test]
    async fn stream_gate_new(
        #[case] public: bool,
        #[case] debug: bool,
        #[case] query: Query,
        #[case] lines: &[Line],
        #[case] want: Result<&str, &str>,
    ) {
        let (state, limiter) = (state(public), limiter(10));
        let app = service(&state, &limiter, debug);
        let lines: Vec<_> = lines.iter().map(|line| line.header()).collect();
        let target = format!("{EVENTS}{}", query.text());
        let response = call(&app, request(&target, &lines)).await;
        match want {
            Ok(set) => {
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()["x-flag-set"], set);
                assert_eq!(limiter.open(), 1);
            }
            Err(body) => {
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
                assert_eq!(text(response).await, body);
                assert_eq!(limiter.stats().peak, 0, "no slot");
            }
        }
    }

    /// The answer of a route that hands out the stream the gate put in the request.
    async fn hand_over(request: Request) -> Response {
        let mut response = Response::new(Body::empty());
        let stream = request.extensions().get::<OpenStream>().cloned();
        if let Some(stream) = stream {
            response.extensions_mut().insert(Arc::new(stream));
        }
        response
    }

    /// The stream the gate admits for `query`, with public flags and `max` open streams.
    async fn admitted(state: &AppState, limiter: &Arc<Limiter>, query: &str) -> Arc<OpenStream> {
        let gate = StreamGate::new(vec![(EVENTS, Transport::Sse)], Arc::clone(limiter));
        let routes = Router::new().route(EVENTS, get(hand_over));
        let app = MainService::keyed(routes, state).with_streams(state, gate);
        let response = call(&app, request(&format!("{EVENTS}{query}"), &[])).await;
        let stream = response.extensions().get::<Arc<OpenStream>>();
        Arc::clone(stream.expect("admitted"))
    }

    #[rstest]
    #[case::the_set_of_a_key(Query::Valid, "first")]
    #[case::the_set_of_another_key(Query::EscapedOtherKey, "second")]
    #[case::the_public_set(Query::Text(""), "@public")]
    #[tokio::test]
    async fn open_stream_flag_set_name(#[case] query: Query, #[case] want: &str) {
        let (state, limiter) = (state(true), limiter(10));
        let stream = admitted(&state, &limiter, &query.text()).await;
        assert_eq!(stream.flag_set_name(), want);
    }

    #[rstest]
    #[case::with_a_key(Query::Valid, false)]
    #[case::without_a_key(Query::Text(""), true)]
    #[tokio::test]
    async fn open_stream_is_anonymous(#[case] query: Query, #[case] want: bool) {
        let (state, limiter) = (state(true), limiter(10));
        let stream = admitted(&state, &limiter, &query.text()).await;
        assert_eq!(stream.is_anonymous(), want);
    }

    #[rstest]
    #[case::a_key_that_is_still_served(Query::Valid, true, true)]
    #[case::a_key_whose_set_is_gone(Query::Valid, false, false)]
    #[case::public_flags_that_are_still_served(Query::Text(""), true, true)]
    #[case::public_flags_that_are_gone(Query::Text(""), false, false)]
    #[tokio::test]
    async fn open_stream_is_allowed(#[case] query: Query, #[case] kept: bool, #[case] want: bool) {
        let (state, limiter) = (state(true), limiter(10));
        let stream = admitted(&state, &limiter, &query.text()).await;
        if !kept {
            state.registry.store(snapshot_of(Vec::new()));
        }
        assert_eq!(stream.is_allowed(&state.registry.load()), want);
    }

    #[rstest]
    #[case::a_slot_that_is_held_keeps_its_place(true, 1)]
    #[case::the_place_is_free_once_the_slot_is_dropped(false, 0)]
    #[tokio::test]
    async fn open_stream_slot(#[case] held: bool, #[case] open: u64) {
        let (state, limiter) = (state(true), limiter(10));
        let stream = admitted(&state, &limiter, "").await;
        let slot = held.then(|| stream.slot());
        drop(stream);
        assert_eq!(limiter.open(), open);
        drop(slot);
        assert_eq!(limiter.open(), 0);
    }

    #[rstest]
    #[case::off(false, REFUSED)]
    #[case::on(true, DEBUG_REFUSED)]
    #[tokio::test]
    async fn stream_gate_with_debug(#[case] debug: bool, #[case] want: &str) {
        let (state, limiter) = (state(false), limiter(10));
        let app = service(&state, &limiter, debug);
        let response = call(&app, request(EVENTS, &[])).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(text(response).await, want);
    }

    const LIMIT: usize = 10_000;
    const PARAM: &str = "apiKey";
    const LOWERED: &str = "apikey";

    fn pad(count: usize) -> String {
        "&x=1".repeat(count)
    }

    #[rstest]
    #[case::limit_minus_one(format!("{PARAM}=k{}", pad(LIMIT - 2)), Some(&b"k"[..]))]
    #[case::the_limit(format!("{PARAM}=k{}", pad(LIMIT - 1)), Some(&b"k"[..]))]
    #[case::limit_plus_one(format!("{PARAM}=k{}", pad(LIMIT)), None)]
    #[case::key_after_the_limit(format!("{}&{PARAM}=k", pad(LIMIT)), None)]
    #[case::huge_query(format!("{PARAM}=k{}", pad(200_000)), None)]
    #[case::empty_pairs(format!("{PARAM}=k{}", "&".repeat(LIMIT + 5)), None)]
    #[case::bad_escape_in_another_value(format!("x=%zz&{PARAM}=k"), Some(&b"k"[..]))]
    #[case::bad_escape_in_another_name(format!("%zz=1&{PARAM}=k&y=2"), Some(&b"k"[..]))]
    #[case::bad_escape_in_the_value(format!("{PARAM}=%zz"), None)]
    #[case::a_good_one_after_a_bad_one(format!("{PARAM}=%zz&{PARAM}=k"), Some(&b"k"[..]))]
    #[case::semicolon_before_the_key(format!("a=1;b=2&{PARAM}=k"), Some(&b"k"[..]))]
    #[case::semicolon_in_the_pair(format!("{PARAM}=k;x=1"), None)]
    #[case::semicolon_in_the_pair_after(format!("{PARAM}=k&b=1;c=2"), Some(&b"k"[..]))]
    #[case::escaped_semicolon(format!("{PARAM}=a%3Bb"), Some(&b"a;b"[..]))]
    #[case::escapes_and_a_plus(format!("{PARAM}=a%20b+c"), Some(&b"a b c"[..]))]
    #[case::escaped_name("api%4Bey=k".to_owned(), Some(&b"k"[..]))]
    #[case::the_name_in_another_case(format!("{LOWERED}=k"), None)]
    #[case::the_first_value_empty(format!("{PARAM}=&{PARAM}=k"), Some(&b""[..]))]
    #[case::no_equals_sign("apiKey".to_owned(), Some(&b""[..]))]
    #[case::two_equals_signs(["apiKey", "=="].concat(), Some(&b"="[..]))]
    #[case::a_cut_escape(format!("{PARAM}=%4"), None)]
    #[case::bytes_that_are_no_text(format!("{PARAM}=%00%ff"), Some(&b"\x00\xff"[..]))]
    #[case::nothing(String::new(), None)]
    fn query_value(#[case] query: String, #[case] want: Option<&[u8]>) {
        assert_eq!(
            semaffore_http::query_value(&query, "apiKey").as_deref(),
            want
        );
    }

    /// The name in the query is decoded before it is compared, as `url.ParseQuery` does.
    #[rstest]
    #[case::a_plus_is_a_space("a+b=1", "a+b", None)]
    #[case::the_decoded_name("a+b=1", "a b", Some(&b"1"[..]))]
    #[case::a_name_that_does_not_parse("%zz=1", "%zz", None)]
    fn query_value_names(#[case] query: &str, #[case] name: &str, #[case] want: Option<&[u8]>) {
        assert_eq!(semaffore_http::query_value(query, name).as_deref(), want);
    }

    const SHARE: &str = "{\"message\":\"Too many open streams for this caller, retry later\"}\n";
    const CAP: &str = "{\"message\":\"Too many open streams, retry later\"}\n";
    const DRAINING: &str = "{\"message\":\"Shutting down, retry later\"}\n";

    /// `open`: the keys of the open streams, empty for no key.
    #[rstest]
    #[case::the_cap(1, &[OTHER_KEY], false, KEY, CAP)]
    #[case::the_share_of_a_key_over_both_transports(10, &[KEY, KEY], false, KEY, SHARE)]
    #[case::the_share_of_the_callers_without_a_key(10, &[""], false, "", SHARE)]
    #[case::the_shutdown(10, &[], true, KEY, DRAINING)]
    #[tokio::test]
    async fn stream_gate_new_refusals(
        #[case] max: u64,
        #[case] open: &[&str],
        #[case] draining: bool,
        #[case] key: &str,
        #[case] want: &str,
    ) {
        let (state, limiter) = (state(true), limiter(max));
        let app = service(&state, &limiter, false);
        // the transports take turns
        let ask = |path: &str, key: &str| {
            // no name is no key
            let value = match key {
                "" => String::new(),
                name => sample_value(name),
            };
            request(&format!("{path}?apiKey={value}"), &[])
        };
        let mut held = Vec::new();
        for (path, key) in [EVENTS, SOCKET].into_iter().cycle().zip(open) {
            let response = call(&app, ask(path, key)).await;
            assert_eq!(response.status(), StatusCode::OK);
            held.push(response);
        }
        if draining {
            limiter.end_all();
        }
        let response = call(&app, ask(EVENTS, key)).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let headers = response.headers();
        assert_eq!(headers[header::RETRY_AFTER], "3");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(text(response).await, want);
        // a stream that ends leaves its place to the next one
        drop(held);
        assert_eq!(limiter.open(), 0);
    }

    #[tokio::test]
    async fn a_503_stream_refusal_with_origin_carries_cors_headers() {
        let (state, limiter) = (state(false), limiter(1));
        let app = service(&state, &limiter, false);
        let key = sample_value(KEY);
        let held = call(&app, request(&format!("{EVENTS}?apiKey={key}"), &[])).await;
        assert_eq!(held.status(), StatusCode::OK);
        let refused = call(
            &app,
            request(
                &format!("{EVENTS}?apiKey={key}"),
                &[("origin", "https://app.example".to_owned())],
            ),
        )
        .await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        let headers = refused.headers();
        assert_eq!(headers[header::RETRY_AFTER], "3");
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        assert_eq!(
            headers[header::ACCESS_CONTROL_EXPOSE_HEADERS],
            "etag,retry-after"
        );
        drop(held);
    }

    #[rstest]
    #[tokio::test]
    async fn the_slot_is_given_back_when_the_handler_panics_or_the_route_does_not_take_it() {
        let (state, limiter) = (state(false), limiter(10));
        let app = service(&state, &limiter, false);
        let key = ("x-api-key", sample_value(KEY));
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
            let mut told = self.0.lock();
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
    #[rstest]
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
            let mut asked = request(
                &format!("{EVENTS}?apiKey={}&{MARKER}=1", sample_value(key)),
                &[],
            );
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
        let (log, told) = (log.text(), told.0.lock().clone());
        assert!(log.contains("change streams refused"), "{log}");
        assert!(told.contains(EVENTS), "{told}");
        for secret in [sample_value(KEY), sample_value(WRONG), MARKER.to_owned()] {
            assert!(!log.contains(&secret), "in the log: {log}");
            assert!(!told.contains(&secret), "in a span: {told}");
        }
    }

    /// Many connects over the cap: every answer is a stream or a 503, and the counts agree with them.
    #[rstest]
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
            asks.spawn(async move {
                call(&app, request(path, &[("x-api-key", sample_value(KEY))])).await
            });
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
            stats
                .refused
                .sse
                .cap
                .saturating_add(stats.refused.websocket.cap),
            ASKS - 7
        );
        assert!(answers.iter().all(|answer| !answer.body().is_end_stream()));
        drop(answers);
        assert_eq!(limiter.open(), 0);
    }

    #[rstest]
    #[case::streams(true)]
    #[case::no_streams(false)]
    #[tokio::test]
    async fn info_shows_the_streams_when_the_relay_serves_them(#[case] served: bool) {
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
        let (streams, want) = if served {
            (Some(limiter), Some(&shown))
        } else {
            (None, None)
        };
        let state = AppState {
            settings: Arc::new(Settings {
                streams,
                sse: Some(semaffore_http::SseSettings {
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
        let body: serde_json::Value = serde_json::from_str(&text(response).await).expect("json");
        assert_eq!(body.get("streams"), want);
    }
}
