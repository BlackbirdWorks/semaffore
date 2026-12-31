//! Status paths: authentication, evaluation errors, unknown routes, body limits, probes, public flag sets.

use rstest::rstest;
use semaffore_testhelpers::word_of;
use serde_json::Value;

use crate::{ADMIN, FLAGS_A, Rig, TENANT, UNKNOWN, standard, standard_files};

type Headers = Vec<(&'static str, String)>;

fn with_key(value: String) -> Headers {
    vec![
        ("X-Api-Key", value),
        ("Content-Type", "application/json".to_owned()),
    ]
}

fn typed(content_type: &str) -> Headers {
    vec![
        ("X-Api-Key", word_of(TENANT)),
        ("Content-Type", content_type.to_owned()),
    ]
}

fn no_key() -> Headers {
    vec![("Content-Type", "application/json".to_owned())]
}

fn subset(got: &Value, want: &Value) -> bool {
    match (got, want) {
        (Value::Object(g), Value::Object(w)) => w
            .iter()
            .all(|(k, v)| g.get(k).is_some_and(|x| subset(x, v))),
        _ => got == want,
    }
}

/// The relay a row asks.
#[derive(Clone, Copy, PartialEq)]
enum Relay {
    /// One keyed flag set.
    Tenant,
    /// As `Tenant`, with a body limit of 64 bytes.
    SmallBody,
    /// Only a public flag set.
    Public,
    /// The keyed flag set next to a public one.
    Mixed,
}

impl Relay {
    async fn start(self) -> Rig {
        let public = "name: open\npublic: true\nflags:\n  - key: flags-a.yaml\n".to_owned();
        match self {
            Self::Tenant => Box::pin(standard()).await,
            Self::SmallBody => {
                Rig::start(&standard_files(), "  evaluation: {maxBodySize: \"64\"}\n").await
            }
            Self::Public => {
                let files = [
                    ("flagsets/open.yaml", public),
                    ("flags-a.yaml", FLAGS_A.to_owned()),
                ];
                Rig::start(&files, "").await
            }
            Self::Mixed => {
                let mut files = standard_files();
                files.push((
                    "flags-b.yaml",
                    "only-public:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n"
                        .to_owned(),
                ));
                files.push((
                    "flagsets/open.yaml",
                    public.replace("flags-a.yaml", "flags-b.yaml"),
                ));
                Rig::start(&files, "").await
            }
        }
    }
}

const ONE: &str = "/ofrep/v1/evaluate/flags/bool-flag";
const ALL: &str = "/ofrep/v1/evaluate/flags";
const STRING: &str = "/ofrep/v1/evaluate/flags/string-flag";
const ONLY_PUBLIC: &str = "/ofrep/v1/evaluate/flags/only-public";
const CTX: &str = r#"{"context":{"targetingKey":"u"}}"#;
const UNAUTHORIZED: &str = r#"{"message":"Unauthorized"}"#;
const NOT_JSON: &str =
    r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=415, message=Unsupported Media Type"}"#;
const TOO_LARGE: &str = r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"the request body is too large: the limit is 64"}"#;

fn plain_basic() -> String {
    format!("Basic {}", word_of("plain pair"))
}

fn basic() -> Headers {
    vec![("Authorization", plain_basic())]
}

fn long_body() -> String {
    format!(r#"{{"context":{{"targetingKey":"{}"}}}}"#, "x".repeat(200))
}

/// Authentication, evaluation errors, unknown routes, body limits and public flag sets. `want` is the part of the body
/// that is held. A public answer of semaphore is private too: its authentication is always on.
#[rstest]
#[case::ok(
    Relay::Tenant,
    ONE,
    with_key(word_of(TENANT)),
    CTX.to_owned(),
    (200, r#"{"key":"bool-flag","variant":"disabled","reason":"TARGETING_MATCH"}"#)
)]
#[case::flag_not_found(
    Relay::Tenant,
    "/ofrep/v1/evaluate/flags/none",
    with_key(word_of(TENANT)),
    CTX.to_owned(),
    (404, r#"{"errorCode":"FLAG_NOT_FOUND","key":"none"}"#)
)]
#[case::no_key(
    Relay::Tenant,
    ONE,
    no_key(),
    CTX.to_owned(),
    (401, r#"{"message":"missing value in request header"}"#)
)]
#[case::unknown_key(Relay::Tenant, ONE, with_key(word_of(UNKNOWN)), CTX.to_owned(), (401, UNAUTHORIZED))]
#[case::admin_key_is_no_client_key(
    Relay::Tenant,
    ONE,
    with_key(word_of(ADMIN)),
    CTX.to_owned(),
    (401, UNAUTHORIZED)
)]
#[case::basic_scheme(
    Relay::Tenant,
    ONE,
    basic(),
    CTX.to_owned(),
    (401, r#"{"message":"invalid value in request header"}"#)
)]
#[case::bulk_unknown_key(Relay::Tenant, ALL, with_key(word_of(UNKNOWN)), CTX.to_owned(), (401, UNAUTHORIZED))]
#[case::missing_context(
    Relay::Tenant,
    ONE,
    with_key(word_of(TENANT)),
    r"{}".to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT","reason":"ERROR"}"#)
)]
#[case::null_context(
    Relay::Tenant,
    ALL,
    with_key(word_of(TENANT)),
    r#"{"context":null}"#.to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT"}"#)
)]
#[case::parse_error(
    Relay::Tenant,
    ONE,
    with_key(word_of(TENANT)),
    r"{".to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=400, message=Bad Request"}"#)
)]
#[case::context_is_not_an_object(
    Relay::Tenant,
    ONE,
    with_key(word_of(TENANT)),
    r#"{"context":5}"#.to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT"}"#)
)]
#[case::not_json_content_type(Relay::Tenant, ONE, typed("text/plain"), CTX.to_owned(), (400, NOT_JSON))]
#[case::null_body_single(
    Relay::Tenant,
    ONE,
    with_key(word_of(TENANT)),
    r"null".to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"Semaphore requires an evaluation context in the request.","reason":"ERROR","key":"bool-flag"}"#)
)]
#[case::null_body_bulk(
    Relay::Tenant,
    ALL,
    with_key(word_of(TENANT)),
    r"null".to_owned(),
    (400, r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"Semaphore requires an evaluation context in the request."}"#)
)]
#[case::json_api_media_type(
    Relay::Tenant,
    ONE,
    typed("application/vnd.api+json"),
    CTX.to_owned(),
    (400, NOT_JSON)
)]
#[case::mixed_case_media_type(Relay::Tenant, ONE, typed("Application/JSON"), CTX.to_owned(), (400, NOT_JSON))]
#[case::media_type_with_a_charset_and_blanks(
    Relay::Tenant,
    ONE,
    typed(" application/json ; charset=utf-8"),
    CTX.to_owned(),
    (200, r#"{"key":"bool-flag","reason":"TARGETING_MATCH"}"#)
)]
#[case::missing_targeting_key(
    Relay::Tenant,
    "/ofrep/v1/evaluate/flags/bucket-flag",
    with_key(word_of(TENANT)),
    r#"{"context":{}}"#.to_owned(),
    (400, r#"{"errorCode":"TARGETING_KEY_MISSING","reason":"ERROR","key":"bucket-flag"}"#)
)]
#[case::unknown_route(
    Relay::Tenant,
    "/nothing",
    with_key(word_of(TENANT)),
    CTX.to_owned(),
    (404, r#"{"message":"Not Found"}"#)
)]
#[case::body_over_the_limit_single(
    Relay::SmallBody,
    ONE,
    with_key(word_of(TENANT)),
    long_body(),
    (400, TOO_LARGE)
)]
#[case::body_over_the_limit_bulk(
    Relay::SmallBody,
    ALL,
    with_key(word_of(TENANT)),
    long_body(),
    (400, r#"{"errorCode":"INVALID_CONTEXT","reason":"ERROR"}"#)
)]
#[case::body_at_the_limit(
    Relay::SmallBody,
    ONE,
    with_key(word_of(TENANT)),
    body_of(64),
    (200, r#"{"key":"bool-flag"}"#)
)]
#[case::body_one_over_the_limit(
    Relay::SmallBody,
    ONE,
    with_key(word_of(TENANT)),
    body_of(65),
    (400, TOO_LARGE)
)]
#[case::public_relay_no_key(Relay::Public, STRING, no_key(), CTX.to_owned(), (200, r#"{"value":"alpha"}"#))]
#[case::public_relay_key_sent(
    Relay::Public,
    STRING,
    with_key("anything".to_owned()),
    CTX.to_owned(),
    (401, UNAUTHORIZED)
)]
#[case::mixed_relay_public_without_key(
    Relay::Mixed,
    ONLY_PUBLIC,
    no_key(),
    CTX.to_owned(),
    (200, r#"{"value":1}"#)
)]
#[case::mixed_relay_keyed_flag_is_not_public(
    Relay::Mixed,
    ONE,
    no_key(),
    CTX.to_owned(),
    (404, r#"{"errorCode":"FLAG_NOT_FOUND"}"#)
)]
#[case::mixed_relay_tenant_key(
    Relay::Mixed,
    ONE,
    with_key(word_of(TENANT)),
    CTX.to_owned(),
    (200, r#"{"key":"bool-flag"}"#)
)]
#[case::mixed_relay_unknown_key(
    Relay::Mixed,
    ONLY_PUBLIC,
    with_key(word_of(UNKNOWN)),
    CTX.to_owned(),
    (401, UNAUTHORIZED)
)]
#[tokio::test]
async fn ofrep_evaluate(
    #[case] relay: Relay,
    #[case] path: &str,
    #[case] headers: Headers,
    #[case] body: String,
    #[case] answer: (u16, &str),
) {
    let (status, want) = answer;
    let rig = relay.start().await;
    let mut request = rig.client.post(rig.url(path)).body(body);
    for (name, value) in &headers {
        request = request.header(*name, value);
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status().as_u16(), status);
    if relay == Relay::Public && status == 200 {
        assert_eq!(response.headers()["cache-control"], "private, no-store");
    }
    let text = response.text().await.unwrap();
    let got: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    let want: Value = serde_json::from_str(want).unwrap();
    assert!(subset(&got, &want), "{text}");
    rig.stop().await;
}

/// A body of exactly `size` bytes that is a valid context.
fn body_of(size: usize) -> String {
    let fixed = r#"{"context":{"targetingKey":""}}"#;
    format!(
        r#"{{"context":{{"targetingKey":"{}"}}}}"#,
        "x".repeat(size.saturating_sub(fixed.len()))
    )
}

#[rstest]
#[case::at_the_limit(64, "HTTP/1.1 200", "bool-flag")]
#[case::one_over_the_limit(65, "HTTP/1.1 400", "the request body is too large: the limit is 64")]
#[tokio::test]
async fn a_chunked_body_is_held_to_the_limit_without_a_length(
    #[case] size: usize,
    #[case] status: &str,
    #[case] holds: &str,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rig = Relay::SmallBody.start().await;
    let address = rig
        .url("")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    let body = body_of(size);
    let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
    let head = format!(
        "POST /ofrep/v1/evaluate/flags/bool-flag HTTP/1.1\r\nHost: x\r\nX-Api-Key: {}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
        word_of(TENANT),
        body.len(),
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with(status), "{answer}");
    assert!(answer.contains(holds), "{answer}");
    rig.stop().await;
}

#[tokio::test]
async fn probes_follow_the_load() {
    let mut prepared = Rig::prepare(&standard_files(), "").await;
    let before = prepared.state.clone();
    let rig_status = std::sync::Arc::clone(&prepared.status);
    let loader = &mut prepared.loader;
    let server_before = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(crate::common_serve::serve(
            listener,
            semaffore_http::router(before),
            async move {
                let _ = stopped.await;
            },
        ));
        (base, stop, task)
    };
    let client = reqwest::Client::new();
    let get = |path: &'static str| {
        let url = format!("{}{path}", server_before.0);
        let client = client.clone();
        async move {
            let response = client.get(url).send().await.unwrap();
            let status = response.status().as_u16();
            let cache = response
                .headers()
                .get("cache-control")
                .map(|v| v.to_str().unwrap().to_owned());
            (status, response.text().await.unwrap(), cache)
        }
    };
    assert_eq!(get("/health").await.0, 200);
    assert_eq!(get("/health").await.1, "{\"initialized\":true}\n");
    assert_eq!(
        get("/livez").await,
        (
            200,
            "{\"live\":true}".to_owned(),
            Some("no-store".to_owned())
        )
    );
    assert_eq!(
        get("/readyz").await.1,
        "{\"reason\":\"starting\",\"ready\":false}"
    );
    assert_eq!(get("/readyz").await.0, 503);
    assert_eq!(get("/startupz").await.0, 503);
    loader.pass().await;
    assert_eq!(
        get("/readyz").await,
        (
            200,
            "{\"state\":\"serving\",\"ready\":true}".to_owned(),
            Some("no-store".to_owned())
        )
    );
    assert_eq!(get("/startupz").await.1, "{\"ready\":true}");
    rig_status.shutting_down();
    assert_eq!(
        get("/readyz").await.1,
        "{\"reason\":\"shutting-down\",\"ready\":false}"
    );
    assert_eq!(get("/livez").await.0, 200);
    let _ = server_before.1.send(());
    let _ = server_before.2.await;
}

#[rstest]
#[case::by_default("", [true, true])]
#[case::turned_off("  versionHeader: false\n", [false, false])]
#[tokio::test]
async fn version_headers_follow_the_setting(#[case] extra: &str, #[case] want: [bool; 2]) {
    let rig = Rig::start(&standard_files(), extra).await;
    let response = rig.client.get(rig.url("/health")).send().await.unwrap();
    let got = ["x-semaphore-version", "x-gofeatureflag-version"]
        .map(|name| response.headers().contains_key(name));
    assert_eq!(got, want);
    rig.stop().await;
}
