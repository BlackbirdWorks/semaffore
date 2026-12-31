//! Property tests of the request headers of the bulk route, through the public router: `If-None-Match`, the date headers
//! and the credential headers, with any bytes a header may carry. Also the date of the config-sync query. A crash found
//! by a run becomes a row of `REGRESSIONS`.

#[cfg(test)]
mod rows {
    use semaffore_testhelpers::snapshot_of;
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    use axum::body::Body;
    use axum::extract::Request;
    use axum::http::{HeaderName, HeaderValue, StatusCode, header};
    use http_body_util::BodyExt;
    use proptest::prelude::{
        Just, ProptestConfig, Strategy, any, prop, prop_assert, prop_assert_eq, prop_oneof,
        proptest,
    };
    use rstest::rstest;
    use semaffore_core::{Registry, Status};
    use semaffore_eval::Queries;
    use semaffore_http::Target;
    use semaffore_http::{AppState, Settings, router};
    use semaffore_testhelpers::FixedClock;
    use semaffore_testhelpers::gofuzz;
    use tower::ServiceExt;

    const LIMIT: Duration = Duration::from_secs(20);
    const STACK: usize = 2 * 1024 * 1024;

    /// Header lines that crashed or hung a run, by name.
    const REGRESSIONS: &[(&str, &str, &[u8])] = &[];

    struct Answer {
        status: StatusCode,
        etag: Option<HeaderValue>,
        body: Vec<u8>,
    }

    fn state() -> AppState {
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![semaffore_testhelpers::flag_set(
            "open".to_owned(),
            Vec::new(),
            (BTreeMap::new(), Queries::default()),
            "v".to_owned(),
            Arc::new(AtomicU64::new(0)),
        )]));
        AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
            settings: Arc::new(Settings::default()),
        }
    }

    /// One bulk evaluation with these header lines, on a bounded thread of the size of a worker.
    fn bulk(lines: Vec<(HeaderName, Vec<u8>)>) -> Answer {
        gofuzz::bounded(LIMIT, STACK, move || {
            let mut request = Request::post("/ofrep/v1/evaluate/flags")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"context":{"targetingKey":"k"}}"#))
                .expect("request");
            for (name, value) in lines {
                let value = HeaderValue::from_bytes(&value).expect("a value the wire can carry");
                request.headers_mut().append(name, value);
            }
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let response = match router(state()).oneshot(request).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                };
                let status = response.status();
                let etag = response.headers().get(header::ETAG).cloned();
                let body = response.into_body().collect().await.expect("body");
                Answer {
                    status,
                    etag,
                    body: body.to_bytes().to_vec(),
                }
            })
        })
        .unwrap()
    }

    fn current_tag() -> String {
        let answer = bulk(Vec::new());
        assert_eq!(answer.status, StatusCode::OK);
        answer
            .etag
            .and_then(|v| v.to_str().ok().map(str::to_owned))
            .expect("an ETag")
    }

    /// Any bytes a header value may hold, and pieces of entity tag syntax.
    fn value() -> impl Strategy<Value = Vec<u8>> {
        let byte = prop_oneof![Just(b'\t'), 0x20_u8..=0x7e, 0x80_u8..=0xff];
        let piece = prop_oneof![
            prop::collection::vec(byte, 0..24),
            prop::sample::select(vec![
                "W/",
                "\"",
                ",",
                " ",
                "*",
                "Bearer ",
                "-",
                "32-",
                "Thu, 01 Jan 1970 00:00:00 GMT"
            ])
            .prop_map(|s| s.as_bytes().to_vec()),
        ];
        prop::collection::vec(piece, 0..6).prop_map(|parts| parts.concat())
    }

    fn conditional() -> impl Strategy<Value = HeaderName> {
        prop::sample::select(vec![
            header::IF_NONE_MATCH,
            header::IF_MODIFIED_SINCE,
            header::IF_UNMODIFIED_SINCE,
            header::DATE,
        ])
    }

    fn any_name() -> impl Strategy<Value = HeaderName> {
        prop_oneof![
            conditional(),
            prop::sample::select(vec![
                header::AUTHORIZATION,
                HeaderName::from_static("x-api-key"),
                header::CONTENT_TYPE,
                header::ORIGIN,
            ]),
        ]
    }

    #[rstest]
    fn regression_header_lines_are_answered() {
        for (name, header, value) in REGRESSIONS {
            let header = HeaderName::from_bytes(header.as_bytes()).expect("header name");
            let status = bulk(vec![(header, value.to_vec())]).status;
            assert!(!status.is_server_error(), "{name}: {status}");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        #[test]
        fn any_header_lines_give_an_answer_or_a_refusal(
            lines in prop::collection::vec((any_name(), value()), 0..5),
        ) {
            let answer = bulk(lines.clone());
            prop_assert!(
                [StatusCode::OK, StatusCode::NOT_MODIFIED, StatusCode::UNAUTHORIZED].contains(&answer.status),
                "{} for {lines:?}", answer.status
            );
        }

        #[test]
        fn a_date_header_changes_nothing(
            lines in prop::collection::vec((conditional(), value()), 0..4),
        ) {
            let dates: Vec<_> = lines.into_iter().filter(|(n, _)| *n != header::IF_NONE_MATCH).collect();
            prop_assert_eq!(bulk(dates).status, StatusCode::OK);
        }

        /// The other items of the list hold neither a quote nor a comma: semaphore reads those as one quoted item.
        #[test]
        fn the_current_tag_is_not_modified(
            weak in any::<bool>(),
            before in "[ -!#-+\\--~]{0,16}",
            after in "[ -!#-+\\--~]{0,16}",
            others in prop::collection::vec(value(), 0..3),
            at in any::<prop::sample::Index>(),
        ) {
            let tag = current_tag();
            let weak = if weak { "W/" } else { "" };
            let mut values = others;
            let place = at.index(values.len().saturating_add(1));
            values.insert(place, format!("{before}, {weak}{tag} ,{after}").into_bytes());
            let answer = bulk(values.into_iter().map(|v| (header::IF_NONE_MATCH, v)).collect());
            prop_assert_eq!(answer.status, StatusCode::NOT_MODIFIED);
            prop_assert!(answer.body.is_empty());
            prop_assert_eq!(answer.etag.as_ref().map(HeaderValue::as_bytes), Some(tag.as_bytes()));
        }

        #[test]
        fn any_config_date_is_read_or_ignored(date in "([0-9TZtz:+. -]{0,40}|\\PC{0,20})") {
            let query = date.bytes().fold(String::new(), |mut all, b| {
                let _ = write!(all, "%{b:02X}");
                all
            });
            let _ = Target::from_query(&format!("flagConfigLastModified={query}"));
        }
    }
}
