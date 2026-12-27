//! The flag key of the single route is one path segment: its escapes are decoded, an encoded slash is part of the key.

/// The check of the `evaluation_request` fuzz target that an answer holds no API key.
#[cfg(test)]
#[path = "../../../fuzz/shared/leak.rs"]
pub mod leak;

#[cfg(test)]
mod rows {
    use std::sync::Arc;

    use axum::body::{Body, Bytes};
    use axum::http::{Request, StatusCode, header};
    use http_body_util::BodyExt;
    use semaffore_core::{Registry, Snapshot, Status};
    use semaffore_eval::Queries;
    use semaffore_http::{AppState, Settings, router};
    use semaffore_testhelpers::FixedClock;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::leak::answer_holds;

    const FLAGS: &str = r#"
"a/b": {variations: {on: slash}, defaultRule: {variation: on}}
"a%2Fb": {variations: {on: written escape}, defaultRule: {variation: on}}
"a b": {variations: {on: blank}, defaultRule: {variation: on}}
"100%": {variations: {on: percent}, defaultRule: {variation: on}}
"é": {variations: {on: letter}, defaultRule: {variation: on}}
"#;

    async fn ask(path: &str) -> (StatusCode, Value) {
        let (status, body) = ask_bytes(path).await;
        let answer = serde_json::from_slice(&body).expect("a JSON answer");
        (status, answer)
    }

    async fn ask_bytes(path: &str) -> (StatusCode, Bytes) {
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
        (status, body.to_bytes())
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

    #[tokio::test]
    async fn an_escape_of_the_answer_does_not_spell_a_word_of_the_key() {
        // the flag key is echoed, and JSON writes its control characters as escapes that end in "f"
        let cases = [
            (
                "the fuzz input",
                "\"r\"currentreaDateTime\"re%1first2\\u0\"flags\"000Time\"/.",
                "\"r\"currentreaDateTime\"re\u{1f}irst2\\u0\"flags\"000Time\"",
            ),
            ("a unit separator", "%1first", "\u{1f}irst"),
            ("a unit separator in upper case", "%1First", "\u{1f}irst"),
            ("a form feed", "%0Cirst", "\u{c}irst"),
            ("a cut unicode escape", "%1first\\u", "\u{1f}irst\\u"),
            (
                "a whole unicode escape as text",
                "%1first\\u0066irst",
                "\u{1f}irst\\u0066irst",
            ),
            (
                "a repeated name",
                "\"flags\"%1first\"flags\"",
                "\"flags\"\u{1f}irst\"flags\"",
            ),
        ];
        for (name, path, key) in cases {
            let (status, body) = ask_bytes(path).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{name}");
            let answer: Value = serde_json::from_slice(&body).expect("a JSON answer");
            assert_eq!(
                (answer.get("errorCode"), answer.get("key")),
                (Some(&json!("FLAG_NOT_FOUND")), Some(&json!(key))),
                "{name}"
            );
            // without these bytes the row would not test the check
            assert!(
                body.windows(5).any(|part| part == b"first"),
                "{name}: {body:?}"
            );
            assert!(!answer_holds(&body, "first"), "{name}: {body:?}");
        }
    }

    #[test]
    fn a_word_that_the_answer_holds_is_found() {
        let cases: [(&str, &[u8], bool); 7] = [
            ("in a value", br#"{"errorDetails":"the first one"}"#, true),
            ("in a name", br#"{"first":1}"#, true),
            (
                "deep in a list",
                br#"{"flags":[{"metadata":{"a":["first"]}}]}"#,
                true,
            ),
            ("written with an escape", br#"{"key":"\u0066irst"}"#, true),
            ("in a body that is not JSON", b"refused: first", true),
            ("spelled by an escape", br#"{"key":"\u001first"}"#, false),
            ("in no body", b"", false),
        ];
        for (name, body, held) in cases {
            assert_eq!(answer_holds(body, "first"), held, "{name}");
        }
    }
}
