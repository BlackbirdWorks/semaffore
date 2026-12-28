//! A request number is a float64 before it is a rule's number, as in semaphore (`jsonkit.Unmarshal`, then
//! `evalcore.ConvertEvaluationCtxFromRequest`): an integer beyond 2^53 is rounded, whatever way it is written.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{Registry, Snapshot, Status};
use semaffore_eval::Queries;
use semaffore_http::{AppState, Settings, router};
use semaffore_testhelpers::FixedClock;
use serde_json::Value;
use tower::ServiceExt;

/// The key of the one flag set.
const KEY: &str = "bnVtYmVycy1rZXk=";

/// Deeper than the levels in which a whole number becomes an integer.
const DEEP: usize = 20;

/// `depth`: how many objects (of one member `a`) the number is in.
#[rstest]
#[case::two_pow_53("below", "9007199254740992", 0, true)]
#[case::two_pow_53_plus_1_rounds_down("below", "9007199254740993", 0, true)]
#[case::two_pow_53_plus_1_is_not_itself("above", "9007199254740993", 0, false)]
#[case::a_float_text_of_two_pow_53("below", "9007199254740992.0", 0, true)]
#[case::u64_beyond_i64("over", "18446744073709551615", 0, true)]
#[case::two_pow_53_plus_1_nested_deep("deep", "9007199254740993", DEEP, true)]
#[tokio::test]
async fn request_integers_are_rounded_as_in_semaphore(
    #[case] flag: &str,
    #[case] number: &str,
    #[case] depth: usize,
    #[case] want: bool,
) {
    let path = ".a".repeat(DEEP);
    let flags = semaffore_testhelpers::flags(&format!(
        "deep:\n  variations: {{on: true, off: false}}\n  targeting:\n    - query: 'x{path} eq 9007199254740992'\n      variation: on\n  defaultRule: {{variation: off}}\n{}",
        "below:\n  variations: {on: true, off: false}\n  targeting:\n    - query: 'x eq 9007199254740992'\n      variation: on\n  defaultRule: {variation: off}\nabove:\n  variations: {on: true, off: false}\n  targeting:\n    - query: 'x eq 9007199254740993'\n      variation: on\n  defaultRule: {variation: off}\nover:\n  variations: {on: true, off: false}\n  targeting:\n    - query: 'x gt 9007199254740992'\n      variation: on\n  defaultRule: {variation: off}\n"
    ))
    .expect("flags")
    .0;
    let queries = Queries::for_flags(flags.values());
    let key = String::from_utf8(STANDARD.decode(KEY).expect("base64")).expect("text");
    let set = semaffore_testhelpers::flag_set(
        "keyed".to_owned(),
        vec![ApiKey::from(key.clone())],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    );
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    let app = router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    });

    let request = Request::post(format!("/ofrep/v1/evaluate/flags/{flag}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-api-key", &key)
        .body(Body::from(format!(
            r#"{{"context":{{"targetingKey":"user","x":{}}}}}"#,
            format_args!(
                "{}{}{}",
                r#"{"a":"#.repeat(depth),
                number,
                "}".repeat(depth)
            )
        )))
        .expect("request");
    let response = match app.oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let body = response.into_body().collect().await.expect("body");
    let answer: Value = serde_json::from_slice(&body.to_bytes()).expect("json");
    assert_eq!(answer["value"], Value::from(want));
}

/// README "Known differences": the limit of the JSON library on a nested context (semaphore reads 10000 levels).
#[rstest]
#[case::under_the_limit(120, true)]
#[case::over_the_limit(130, false)]
fn a_context_has_a_nesting_limit(#[case] depth: usize, #[case] read: bool) {
    let body = format!(
        r#"{{"context":{}1{}}}"#,
        r#"{"a":"#.repeat(depth),
        "}".repeat(depth)
    );
    assert_eq!(
        semaffore_http::decode_context(body.as_bytes()).is_ok(),
        read
    );
}
