//! A request number is a float64 before it is a rule's number, as in semaphore (`jsonkit.Unmarshal`, then
//! `evalcore.ConvertEvaluationCtxFromRequest`): an integer beyond 2^53 is rounded, whatever way it is written.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use semaffore_config::ApiKey;
use semaffore_core::state::{Registry, Snapshot, Status};
use semaffore_eval::Queries;
use semaffore_http::server::{AppState, Settings, router};
use semaffore_testhelpers::FixedClock;
use serde_json::Value;
use tower::ServiceExt;

/// The key of the one flag set.
const KEY: &str = "bnVtYmVycy1rZXk=";

struct Case {
    name: &'static str,
    flag: &'static str,
    number: &'static str,
    want: bool,
}

const fn case(name: &'static str, flag: &'static str, number: &'static str, want: bool) -> Case {
    Case {
        name,
        flag,
        number,
        want,
    }
}

#[tokio::test]
async fn request_integers_are_rounded_as_in_semaphore() {
    let flags = semaffore_testhelpers::flags(
        "below:\n  variations: {on: true, off: false}\n  targeting:\n    - query: 'x eq 9007199254740992'\n      variation: on\n  defaultRule: {variation: off}\nabove:\n  variations: {on: true, off: false}\n  targeting:\n    - query: 'x eq 9007199254740993'\n      variation: on\n  defaultRule: {variation: off}\n",
    )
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

    let cases = [
        case("2^53", "below", "9007199254740992", true),
        case("2^53 + 1 rounds down", "below", "9007199254740993", true),
        case("2^53 + 1 is not itself", "above", "9007199254740993", false),
        case("a float text of 2^53", "below", "9007199254740992.0", true),
        case("u64 beyond i64", "below", "18446744073709551615", false),
    ];
    for case in cases {
        let request = Request::post(format!("/ofrep/v1/evaluate/flags/{}", case.flag))
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-api-key", &key)
            .body(Body::from(format!(
                r#"{{"context":{{"targetingKey":"user","x":{}}}}}"#,
                case.number
            )))
            .expect("request");
        let response = match app.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let body = response.into_body().collect().await.expect("body");
        let answer: Value = serde_json::from_slice(&body.to_bytes()).expect("json");
        assert_eq!(answer["value"], Value::from(case.want), "{}", case.name);
    }
}
