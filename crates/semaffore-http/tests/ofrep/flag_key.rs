//! The flag key of the single route is one path segment: its escapes are decoded, an encoded slash is part of the key.

/// The check of the `evaluation_request` fuzz target that an answer holds no API key.
#[cfg(test)]
#[path = "../../../../fuzz/shared/leak.rs"]
pub(crate) mod leak;

#[cfg(test)]
mod rows {
    use crate::common::app_state;
    use semaffore_testhelpers::snapshot_of;
    use std::sync::Arc;

    use axum::body::{Body, Bytes};
    use axum::http::{Request, StatusCode, header};
    use http_body_util::BodyExt;
    use rstest::rstest;
    use semaffore_core::Registry;
    use semaffore_eval::Queries;
    use semaffore_http::{Settings, router};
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
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![semaffore_testhelpers::flag_set(
            "open".to_owned(),
            Vec::new(),
            (flags, queries),
            "v".to_owned(),
            Arc::default(),
        )]));
        let app = router(app_state(registry, Settings::default()));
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

    #[rstest]
    #[case::an_encoded_slash("a%2Fb", "a/b", "slash")]
    #[case::an_encoded_slash_in_lower_case("a%2fb", "a/b", "slash")]
    #[case::an_escape_is_decoded_once("a%252Fb", "a%2Fb", "written escape")]
    #[case::an_encoded_blank("a%20b", "a b", "blank")]
    #[case::an_encoded_percent_sign("100%25", "100%", "percent")]
    #[case::encoded_utf_8("%C3%A9", "é", "letter")]
    #[tokio::test]
    async fn post_ofrep_v1_evaluate_flags_key(
        #[case] path: &str,
        #[case] key: &str,
        #[case] value: &str,
    ) {
        let (status, answer) = ask(path).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            (answer.get("key"), answer.get("value")),
            (Some(&json!(key)), Some(&json!(value)))
        );
    }

    #[rstest]
    #[case::a_slash_that_is_not_encoded_is_another_path("a/b")]
    #[case::two_slashes_that_are_not_encoded("a/b/c")]
    #[tokio::test]
    async fn post_ofrep_v1_evaluate_flags_key_paths(#[case] path: &str) {
        let (status, answer) = ask(path).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(answer, json!({"message": "Not Found"}));
    }

    // the flag key is echoed, and JSON writes its control characters as escapes that end in "f"
    #[rstest]
    #[case::the_fuzz_input(
        "\"r\"currentreaDateTime\"re%1first2\\u0\"flags\"000Time\"/.",
        "\"r\"currentreaDateTime\"re\u{1f}irst2\\u0\"flags\"000Time\""
    )]
    #[case::a_unit_separator("%1first", "\u{1f}irst")]
    #[case::a_unit_separator_in_upper_case("%1First", "\u{1f}irst")]
    #[case::a_form_feed("%0Cirst", "\u{c}irst")]
    #[case::a_cut_unicode_escape("%1first\\u", "\u{1f}irst\\u")]
    #[case::a_whole_unicode_escape_as_text("%1first\\u0066irst", "\u{1f}irst\\u0066irst")]
    #[case::a_repeated_name("\"flags\"%1first\"flags\"", "\"flags\"\u{1f}irst\"flags\"")]
    #[tokio::test]
    async fn post_ofrep_v1_evaluate_flags_key_errors(#[case] path: &str, #[case] key: &str) {
        let (status, body) = ask_bytes(path).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let answer: Value = serde_json::from_slice(&body).expect("a JSON answer");
        assert_eq!(
            (answer.get("errorCode"), answer.get("key")),
            (Some(&json!("FLAG_NOT_FOUND")), Some(&json!(key)))
        );
        // without these bytes the row would not test the check
        assert!(body.windows(5).any(|part| part == b"first"), "{body:?}");
        assert!(!answer_holds(&body, "first"), "{body:?}");
    }

    #[rstest]
    #[case::in_a_value(br#"{"errorDetails":"the first one"}"#, true)]
    #[case::in_a_name(br#"{"first":1}"#, true)]
    #[case::deep_in_a_list(br#"{"flags":[{"metadata":{"a":["first"]}}]}"#, true)]
    #[case::written_with_an_escape(br#"{"key":"\u0066irst"}"#, true)]
    #[case::under_the_first_of_a_repeated_name(br#"{"a":"first","a":1}"#, true)]
    #[case::in_a_body_that_goes_on_after_json(br"{} first", true)]
    #[case::in_a_body_that_is_not_json(b"refused: first", true)]
    #[case::spelled_by_an_escape(br#"{"key":"\u001first"}"#, false)]
    #[case::in_no_body(b"", false)]
    fn a_word_that_the_answer_holds_is_found(#[case] body: &[u8], #[case] held: bool) {
        assert_eq!(answer_holds(body, "first"), held);
    }
}
