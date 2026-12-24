//! The flag key of the single route is one path segment: its escapes are decoded, an encoded slash is part of the key.

#[cfg(test)]
mod rows {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use http_body_util::BodyExt;
    use semaffore_core::state::{Registry, Snapshot, Status};
    use semaffore_eval::Queries;
    use semaffore_http::server::{AppState, Settings, router};
    use semaffore_testhelpers::FixedClock;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    const FLAGS: &str = r#"
"a/b": {variations: {on: slash}, defaultRule: {variation: on}}
"a%2Fb": {variations: {on: written escape}, defaultRule: {variation: on}}
"a b": {variations: {on: blank}, defaultRule: {variation: on}}
"100%": {variations: {on: percent}, defaultRule: {variation: on}}
"é": {variations: {on: letter}, defaultRule: {variation: on}}
"#;

    async fn ask(path: &str) -> (StatusCode, Value) {
        let flags = semaffore_testhelpers::flags(FLAGS).expect("flags").0;
        let queries = Queries::for_flags(flags.values());
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(vec![semaffore_testhelpers::flag_set(
            "open".to_owned(),
            Vec::new(),
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        )]));
        let app = router(AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
            settings: Arc::new(Settings::default()),
        });
        let request = Request::post(format!("/ofrep/v1/evaluate/flags/{path}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"context":{"targetingKey":"k"}}"#))
            .expect("request");
        let response = match app.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = response.into_body().collect().await.expect("body");
        let answer = serde_json::from_slice(&body.to_bytes()).expect("a JSON answer");
        (status, answer)
    }

    #[tokio::test]
    async fn a_flag_whose_key_needs_an_escape_is_served() {
        struct Case {
            name: &'static str,
            path: &'static str,
            key: &'static str,
            value: &'static str,
        }
        let cases = [
            Case {
                name: "an encoded slash",
                path: "a%2Fb",
                key: "a/b",
                value: "slash",
            },
            Case {
                name: "an encoded slash in lower case",
                path: "a%2fb",
                key: "a/b",
                value: "slash",
            },
            Case {
                name: "an escape is decoded once",
                path: "a%252Fb",
                key: "a%2Fb",
                value: "written escape",
            },
            Case {
                name: "an encoded blank",
                path: "a%20b",
                key: "a b",
                value: "blank",
            },
            Case {
                name: "an encoded percent sign",
                path: "100%25",
                key: "100%",
                value: "percent",
            },
            Case {
                name: "encoded UTF-8",
                path: "%C3%A9",
                key: "é",
                value: "letter",
            },
        ];
        for case in cases {
            let (status, answer) = ask(case.path).await;
            assert_eq!(status, StatusCode::OK, "{}: {answer}", case.name);
            assert_eq!(
                (answer.get("key"), answer.get("value")),
                (Some(&json!(case.key)), Some(&json!(case.value))),
                "{}",
                case.name
            );
        }
    }

    #[tokio::test]
    async fn a_slash_that_is_not_encoded_is_another_path() {
        let (status, answer) = ask("a/b").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(answer, json!({"message": "Not Found"}));
    }
}
