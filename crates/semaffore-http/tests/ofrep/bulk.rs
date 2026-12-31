//! `POST /ofrep/v1/evaluate/flags`: the answer for every flag of a public flag set.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use rstest::rstest;
use semaffore_core::Registry;
use semaffore_eval::Queries;
use semaffore_http::{Settings, router};
use semaffore_testhelpers::snapshot_of;
use serde_json::Value;
use tower::ServiceExt;

use crate::common::app_state;

const FLAGS: &str = "a: {variations: {on: one}, defaultRule: {variation: on}}\nb: {variations: {on: two}, defaultRule: {variation: on}}\n";

/// The answer of a relay with the flags `a` and `b` to `body`.
async fn ask(content_type: &str, body: &'static str) -> (StatusCode, Value) {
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
    let request = Request::post("/ofrep/v1/evaluate/flags")
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .expect("request");
    let response = match app.oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let status = response.status();
    let body = response.into_body().collect().await.expect("body");
    let answer = serde_json::from_slice(&body.to_bytes()).expect("json");
    (status, answer)
}

/// The keys and values of the flags of an answer, in order.
fn answered(answer: &Value) -> Vec<(&str, &str)> {
    let flags = answer["flags"].as_array().into_iter().flatten();
    flags
        .filter_map(|flag| Some((flag["key"].as_str()?, flag["value"].as_str()?)))
        .collect()
}

#[rstest]
#[case::a_context(r#"{"context":{"targetingKey":"user"}}"#)]
#[case::a_context_without_a_targeting_key(r#"{"context":{}}"#)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags(#[case] body: &'static str) {
    let (status, answer) = ask("application/json", body).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answered(&answer), [("a", "one"), ("b", "two")]);
}

#[rstest]
#[case::not_json("application/json", "{")]
#[case::a_list_for_the_body("application/json", "[]")]
#[case::another_content_type("text/plain", "{}")]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_errors(
    #[case] content_type: &str,
    #[case] body: &'static str,
) {
    let (status, answer) = ask(content_type, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert_eq!(answer["errorCode"], "INVALID_CONTEXT");
}
