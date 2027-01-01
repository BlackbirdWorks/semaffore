//! The bytes of the evaluation answers, member by member, as Go writes them.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, header};
use http_body_util::BodyExt;
use rstest::rstest;
use semaffore_core::Registry;
use semaffore_eval::Queries;
use semaffore_http::{Settings, router};
use semaffore_testhelpers::snapshot_of;
use tower::ServiceExt;

use crate::common::app_state;

const FLAGS: &str = r#"
"a<flag>": {variations: {"v&1": true}, defaultRule: {variation: "v&1"}}
float: {variations: {on: 0.0000001}, defaultRule: {variation: on}}
integer: {variations: {on: -42}, defaultRule: {variation: on}}
list: {variations: {on: [1.0, 1.5, "<", null]}, defaultRule: {variation: on}}
nested: {variations: {on: {z: 1e30, a: {b: null}}}, defaultRule: {variation: on}}
nothing: {variations: {on: null}, defaultRule: {variation: on}}
split: {variations: {on: "q\"\\\t", off: "q\"\\\t"}, defaultRule: {percentage: {on: 50, off: 50}}}
unservable: {variations: {a: 1}, defaultRule: {}}
unheld: {variations: {on: 1}, metadata: {nested: [1]}, defaultRule: {variation: on}}
"#;

/// The body a relay with the flags above answers to a `POST` of `body` to `path`.
async fn ask(path: &str, body: &'static str) -> String {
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
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("request");
    let response = match app.oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let bytes = response.into_body().collect().await.expect("body");
    String::from_utf8(bytes.to_bytes().to_vec()).expect("utf8")
}

const USER: &str = r#"{"context":{"targetingKey":"user"}}"#;

#[rstest]
#[case::escaped_key_and_variant("a%3Cflag%3E", concat!(r#"{"key":"a\u003cflag\u003e","value":true,"reason":"STATIC","variant":"v\u00261","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::a_float_with_an_exponent("float", concat!(r#"{"key":"float","value":1e-7,"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::an_integer("integer", concat!(r#"{"key":"integer","value":-42,"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::a_list("list", concat!(r#"{"key":"list","value":[1,1.5,"\u003c",null],"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::an_object("nested", concat!(r#"{"key":"nested","value":{"a":{"b":null},"z":1e+30},"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::a_null("nothing", concat!(r#"{"key":"nothing","value":null,"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::a_split("split", concat!(r#"{"key":"split","value":"q\"\\\t","reason":"SPLIT","variant":"off","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::metadata_filtered_to_nothing("unheld", concat!(r#"{"key":"unheld","value":1,"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::a_flag_that_cannot_be_served("unservable", concat!(r#"{"errorCode":"FLAG_CONFIG","errorDetails":"Error while evaluating the flag: unservable","reason":"ERROR","key":"unservable"}"#, "\n"))]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_key(#[case] key: &str, #[case] want: &str) {
    let path = format!("/ofrep/v1/evaluate/flags/{key}");
    assert_eq!(ask(&path, USER).await, want);
}

#[rstest]
#[case::without_event_streams(USER, concat!(r#"{"flags":[{"key":"a\u003cflag\u003e","value":true,"reason":"STATIC","variant":"v\u00261"},{"key":"float","value":1e-7,"reason":"STATIC","variant":"on"},{"key":"integer","value":-42,"reason":"STATIC","variant":"on"},{"key":"list","value":[1,1.5,"\u003c",null],"reason":"STATIC","variant":"on"},{"key":"nested","value":{"a":{"b":null},"z":1e+30},"reason":"STATIC","variant":"on"},{"key":"nothing","value":null,"reason":"STATIC","variant":"on"},{"key":"split","value":"q\"\\\t","reason":"SPLIT","variant":"off"},{"key":"unheld","value":1,"reason":"STATIC","variant":"on"},{"key":"unservable","reason":"ERROR","variant":"","errorCode":"FLAG_CONFIG","errorDetails":"Error while evaluating the flag: unservable"}]}"#, "\n"))]
#[case::a_list_that_names_nothing_held(
    r#"{"context":{"targetingKey":"user","semaphore":{"flagList":["none"]}}}"#,
    concat!(r#"{"flags":[]}"#, "\n")
)]
#[case::an_escaped_key(
    r#"{"context":{"targetingKey":"user","semaphore":{"flagList":["a<flag>"]}}}"#,
    concat!(r#"{"flags":[{"key":"a\u003cflag\u003e","value":true,"reason":"STATIC","variant":"v\u00261"}]}"#, "\n")
)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags(#[case] body: &'static str, #[case] want: &str) {
    assert_eq!(ask("/ofrep/v1/evaluate/flags", body).await, want);
}
