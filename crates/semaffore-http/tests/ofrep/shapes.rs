//! The bytes of the evaluation answers, member by member, as Go writes them.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, header};
use http_body_util::BodyExt;
use rstest::rstest;
use semaffore_core::{Registry, SetSource, Source, Status};
use semaffore_eval::Queries;
use semaffore_http::{Settings, router};
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{Steps, snapshot_of};
use tower::ServiceExt;

use crate::common::app_state;
use crate::files::Files;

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

/// A snapshot of one open flag set with `flags`.
fn publish(registry: &Registry, flags: &str) {
    let flags = semaffore_testhelpers::flags(flags).expect("flags").0;
    let queries = Queries::for_flags(flags.values());
    registry.store(snapshot_of(vec![semaffore_testhelpers::flag_set(
        "open".to_owned(),
        Vec::new(),
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )]));
}

/// The body that the relay over `registry` answers to a `POST` of `body` to `path`.
async fn ask_of(registry: &Arc<Registry>, path: &str, body: &'static str) -> String {
    let app = router(app_state(Arc::clone(registry), Settings::default()));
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

/// The body a relay with the flags above answers to a `POST` of `body` to `path`.
async fn ask(path: &str, body: &'static str) -> String {
    let registry = Arc::new(Registry::default());
    publish(&registry, FLAGS);
    ask_of(&registry, path, body).await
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

/// Flags with every class of character that Go escapes, in each place of an answer, and one flag whose rule answers one
/// user while its default answers the others.
const ESCAPES: &str = r#"
"k<>&\u2028\u2029\n\r\t\u0001\b\f": {variations: {"v<>&\u2028\u2029\n\u0001\b\f": "s<>&\u2028\u2029\n\r\t\u0001\b\f"}, metadata: {"m<>&\u2029\b": "n<>&\u2028\n\r\t\u0001\f", nest: {"<": "<"}, num: 1e30}, defaultRule: {variation: "v<>&\u2028\u2029\n\u0001\b\f"}}
targeted: {variations: {a: {"<n>": ["&", "\u2028"]}, b: "b&"}, metadata: {team: "<core>"}, targeting: [{name: "r<1>\u2029", query: 'targetingKey eq "user"', variation: a}], defaultRule: {variation: b}}
"#;

const OTHER: &str = r#"{"context":{"targetingKey":"other"}}"#;

const FOR_USER: &str = concat!(
    r#"{"flags":[{"key":"k\u003c\u003e\u0026\u2028\u2029\n\r\t\u0001\b\f","value":"s\u003c\u003e\u0026\u2028\u2029\n\r\t\u0001\b\f","reason":"STATIC","variant":"v\u003c\u003e\u0026\u2028\u2029\n\u0001\b\f","metadata":{"m\u003c\u003e\u0026\u2029\b":"n\u003c\u003e\u0026\u2028\n\r\t\u0001\f","num":1e+30}},{"key":"targeted","value":{"\u003cn\u003e":["\u0026","\u2028"]},"reason":"TARGETING_MATCH","variant":"a","metadata":{"evaluatedRuleName":"r\u003c1\u003e\u2029","team":"\u003ccore\u003e"}}]}"#,
    "\n"
);

const FOR_OTHER: &str = concat!(
    r#"{"flags":[{"key":"k\u003c\u003e\u0026\u2028\u2029\n\r\t\u0001\b\f","value":"s\u003c\u003e\u0026\u2028\u2029\n\r\t\u0001\b\f","reason":"STATIC","variant":"v\u003c\u003e\u0026\u2028\u2029\n\u0001\b\f","metadata":{"m\u003c\u003e\u0026\u2029\b":"n\u003c\u003e\u0026\u2028\n\r\t\u0001\f","num":1e+30}},{"key":"targeted","value":"b\u0026","reason":"TARGETING_MATCH","variant":"b","metadata":{"semaphore_defaultRule":true,"team":"\u003ccore\u003e"}}]}"#,
    "\n"
);

/// The same answers, whether the relay writes them for the first time or holds them from a request before.
#[rstest]
#[case::written_then_held(&[(USER, FOR_USER), (USER, FOR_USER)])]
#[case::another_rule_after_a_held_one(&[(USER, FOR_USER), (OTHER, FOR_OTHER), (USER, FOR_USER)])]
#[case::the_default_first(&[(OTHER, FOR_OTHER), (USER, FOR_USER), (OTHER, FOR_OTHER)])]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_again(#[case] asked: &[(&'static str, &str)]) {
    let registry = Arc::new(Registry::default());
    publish(&registry, ESCAPES);
    for (body, want) in asked {
        assert_eq!(
            ask_of(&registry, "/ofrep/v1/evaluate/flags", body).await,
            *want
        );
    }
}

#[rstest]
#[case::a_value(
    "f: {variations: {on: 1}, defaultRule: {variation: on}}",
    "f: {variations: {on: 2}, defaultRule: {variation: on}}"
)]
#[case::metadata(
    "f: {variations: {on: 1}, metadata: {a: x}, defaultRule: {variation: on}}",
    "f: {variations: {on: 1}, metadata: {a: y}, defaultRule: {variation: on}}"
)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_after_a_reload(#[case] before: &str, #[case] after: &str) {
    let registry = Arc::new(Registry::default());
    publish(&registry, before);
    let old = ask_of(&registry, "/ofrep/v1/evaluate/flags", USER).await;
    publish(&registry, after);
    let new = ask_of(&registry, "/ofrep/v1/evaluate/flags", USER).await;
    let fresh = Arc::new(Registry::default());
    publish(&fresh, after);
    assert_ne!(new, old);
    assert_eq!(new, ask_of(&fresh, "/ofrep/v1/evaluate/flags", USER).await);
}

#[rstest]
#[case::escaped_key_and_variant("a%3Cflag%3E", concat!(r#"{"key":"a\u003cflag\u003e","value":true,"reason":"STATIC","variant":"v\u00261","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[case::an_object("nested", concat!(r#"{"key":"nested","value":{"a":{"b":null},"z":1e+30},"reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#, "\n"))]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_key_again(#[case] key: &str, #[case] want: &str) {
    let registry = Arc::new(Registry::default());
    publish(&registry, FLAGS);
    let path = format!("/ofrep/v1/evaluate/flags/{key}");
    for _ in 0..2 {
        assert_eq!(ask_of(&registry, &path, USER).await, want);
    }
}

/// A value too long to be kept is answered the same each time, beside a short one of the same flag set.
#[rstest]
#[case::one_flag("/ofrep/v1/evaluate/flags/long", r#"{"key":"long","value":"#, r#","reason":"STATIC","variant":"on","metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}}"#)]
#[case::bulk(
    "/ofrep/v1/evaluate/flags",
    r#"{"flags":[{"key":"long","value":"#,
    r#","reason":"STATIC","variant":"on"}]}"#
)]
#[tokio::test]
async fn post_a_long_value_again(#[case] path: &str, #[case] before: &str, #[case] after: &str) {
    let value = format!("\"{}\"", "a".repeat(4096));
    let registry = Arc::new(Registry::default());
    publish(
        &registry,
        &format!("long: {{variations: {{on: {value}}}, defaultRule: {{variation: on}}}}"),
    );
    let want = format!("{before}{value}{after}\n");
    for _ in 0..3 {
        assert_eq!(ask_of(&registry, path, USER).await, want);
    }
}

const BEFORE_RELOAD: &str = concat!(
    "changes: {variations: {on: 1}, defaultRule: {variation: on}}\n",
    "stays: {variations: {on: \"<s>\"}, metadata: {a: x}, defaultRule: {variation: on}}\n",
);

const STAYS: &str = r#"{"key":"stays","value":"\u003cs\u003e","reason":"STATIC","variant":"on","metadata":{"a":"x"}}"#;

/// A reload through the loader, which keeps what it prepared for a flag that did not change: the changed flag is
/// answered anew and the unchanged one with the same bytes.
#[rstest]
#[case::a_value(
    "changes: {variations: {on: 2}, defaultRule: {variation: on}}\n",
    r#"{"key":"changes","value":2,"reason":"STATIC","variant":"on"}"#
)]
#[case::metadata(
    "changes: {variations: {on: 1}, metadata: {b: y}, defaultRule: {variation: on}}\n",
    r#"{"key":"changes","value":1,"reason":"STATIC","variant":"on","metadata":{"b":"y"}}"#
)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_after_a_loader_pass(
    #[case] changed: &str,
    #[case] want: &str,
) {
    let files = Files::default();
    files.put(
        "sets/open.yaml",
        "public: true\nflags:\n  - {key: flags/f.yaml}\n",
    );
    files.put("flags/f.yaml", BEFORE_RELOAD);
    let registry = Arc::new(Registry::default());
    let mut loader = loader_over(&files, &registry);
    loader.pass().await;
    let old = ask_of(&registry, "/ofrep/v1/evaluate/flags", USER).await;
    let held = r#"{"key":"changes","value":1,"reason":"STATIC","variant":"on"}"#;
    assert_eq!(old, format!("{{\"flags\":[{held},{STAYS}]}}\n"));
    let stays = BEFORE_RELOAD.lines().nth(1).unwrap_or_default();
    files.put("flags/f.yaml", &format!("{changed}{stays}\n"));
    loader.pass().await;
    let new = ask_of(&registry, "/ofrep/v1/evaluate/flags", USER).await;
    assert_eq!(new, format!("{{\"flags\":[{want},{STAYS}]}}\n"));
}

/// A loader of the flag sets that `files` defines under `sets/`.
fn loader_over(files: &Files, registry: &Arc<Registry>) -> Steps {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(files.clone());
    Steps::new(Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(registry),
        Arc::new(Status::new()),
    ))
}

/// A flag set too large to be written in one turn, every third flag with a value too long to be kept: the same bytes,
/// written for the first time and again.
#[rstest]
#[case::one_turn(256)]
#[case::one_more_than_a_turn(257)]
#[case::several_turns(600)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_of_a_large_set(#[case] count: usize) {
    let long = "a".repeat(1100);
    let value = |index: usize| {
        if index.is_multiple_of(3) {
            format!("\"<{long}\"")
        } else {
            format!("{index}")
        }
    };
    let flags: Vec<String> = (0..count)
        .map(|index| {
            let value = value(index);
            format!(
                "f{index:03}: {{variations: {{on: {value}}}, defaultRule: {{variation: on}}}}\n"
            )
        })
        .collect();
    let items: Vec<String> = (0..count)
        .map(|index| {
            let value = value(index).replace('<', "\\u003c");
            format!(r#"{{"key":"f{index:03}","value":{value},"reason":"STATIC","variant":"on"}}"#)
        })
        .collect();
    let want = format!("{{\"flags\":[{}]}}\n", items.join(","));
    let registry = Arc::new(Registry::default());
    publish(&registry, &flags.concat());
    for _ in 0..2 {
        assert_eq!(
            ask_of(&registry, "/ofrep/v1/evaluate/flags", USER).await,
            want
        );
    }
}
