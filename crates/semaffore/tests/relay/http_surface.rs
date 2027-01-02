//! The HTTP surface: CORS, the answers for a wrong method, the ops port and its keys.
//!
//! Expectations follow semaphore `internal/relay/api` (`browserPolicy`, `cors_test.go`, `testdata/fixtures/open`).

use crate::common_serve::serve;
use crate::from_bootstrap::from_bootstrap;
use reqwest::Method;
use rstest::rstest;
use semaffore_http::ops_router;
use semaffore_testhelpers::word_of;
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::{Rig, standard};

type Headers = &'static [(&'static str, &'static str)];

const ORIGIN: (&str, &str) = ("origin", "https://example.com");

const FULL_VARY: &str = "Authorization, X-API-Key, Origin";

/// The preflights and simple requests of the policy, and `Vary` on the answers outside the probes. `want`: the headers
/// the answer holds; `absent`: those it lacks.
#[rstest]
#[case::preflight_allowed((Method::OPTIONS, "/ofrep/v1/evaluate/flags"), &[
                ORIGIN,
                ("access-control-request-method", "POST"),
                (
                    "access-control-request-headers",
                    "content-type,authorization",
                ),
            ], 200, &[
                ("access-control-allow-origin", "*"),
                (
                    "access-control-allow-methods",
                    "GET,HEAD,PUT,PATCH,POST,DELETE",
                ),
                ("access-control-allow-headers", "content-type,authorization"),
                ("vary", FULL_VARY),
                ("x-content-type-options", "nosniff"),
            ], &["access-control-max-age", "access-control-allow-credentials"])]
#[case::preflight_without_request_headers_unknown_path(
    (Method::OPTIONS, "/nope"),
    &[ORIGIN, ("access-control-request-method", "GET")],
    200,
    &[("access-control-allow-origin", "*")],
    &["access-control-allow-headers"]
)]
#[case::preflight_method_not_in_the_list((Method::OPTIONS, "/ofrep/v1/evaluate/flags"), &[ORIGIN, ("access-control-request-method", "TRACE")], 200, &[
                ("access-control-allow-origin", "*"),
                (
                    "access-control-allow-methods",
                    "GET,HEAD,PUT,PATCH,POST,DELETE",
                ),
            ], &[])]
#[case::preflight_header_name_is_not_a_token((Method::OPTIONS, "/ofrep/v1/evaluate/flags"), &[
                ORIGIN,
                ("access-control-request-method", "POST"),
                ("access-control-request-headers", "bad header"),
            ], 200, &[("access-control-allow-origin", "*")], &[])]
#[case::options_without_origin_is_no_preflight(
    (Method::OPTIONS, "/ofrep/v1/evaluate/flags"),
    &[],
    404,
    &[],
    &["access-control-allow-origin"]
)]
#[case::simple_request_with_origin((Method::GET, "/nope"), &[ORIGIN], 404, &[
                ("access-control-allow-origin", "*"),
                ("access-control-expose-headers", "etag,retry-after"),
                ("vary", "Authorization, X-API-Key, Origin"),
            ], &["access-control-allow-credentials"])]
#[case::health_with_origin(
    (Method::GET, "/health"),
    &[ORIGIN],
    200,
    &[("access-control-allow-origin", "*"), ("vary", "Origin")],
    &[]
)]
#[case::no_origin_no_grant((Method::GET, "/health"), &[], 200, &[], &[
                "access-control-allow-origin",
                "access-control-expose-headers",
            ])]
#[case::ofrep_a_401_without_an_origin(
    (Method::POST, "/ofrep/v1/evaluate/flags"),
    &[],
    401,
    &[("vary", FULL_VARY)],
    &["access-control-allow-origin"]
)]
#[case::ofrep_a_401_with_an_origin(
    (Method::POST, "/ofrep/v1/evaluate/flags"),
    &[ORIGIN],
    401,
    &[
        ("vary", FULL_VARY),
        ("access-control-allow-origin", "*"),
        ("access-control-expose-headers", "etag,retry-after"),
    ],
    &[]
)]
#[case::a_404_without_an_origin(
    (Method::GET, "/nope"),
    &[],
    404,
    &[("vary", FULL_VARY)],
    &["access-control-allow-origin"]
)]
#[case::empty_origin_is_no_origin((Method::GET, "/nope"), &[("origin", "")], 404, &[("vary", FULL_VARY)], &[
                "access-control-allow-origin",
                "access-control-expose-headers",
            ])]
#[case::options_with_origin_and_empty_request_method_is_preflight(
    (Method::OPTIONS, "/ofrep/v1/evaluate/flags"),
    &[ORIGIN, ("access-control-request-method", "")],
    200,
    &[
        ("access-control-allow-origin", "*"),
        (
            "access-control-allow-methods",
            "GET,HEAD,PUT,PATCH,POST,DELETE",
        ),
        ("vary", FULL_VARY),
    ],
    &[]
)]
#[tokio::test]
async fn browser_policy(
    #[case] request: (Method, &str),
    #[case] headers: Headers,
    #[case] status: u16,
    #[case] want: Headers,
    #[case] absent: &[&str],
) {
    let (method, path) = request;
    let rig = Box::pin(standard()).await;
    let mut request = rig.client.request(method, rig.url(path));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status().as_u16(), status);
    for (name, want) in want {
        let got: Vec<_> = response
            .headers()
            .get_all(*name)
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(got.join(", "), *want, "{name}");
    }
    for name in absent {
        assert!(response.headers().get(*name).is_none(), "{name}");
    }
    rig.stop().await;
}

/// `Vary: Origin` is on every answer the policy covers, with no `Origin`, an empty one or two of them (a cache must not
/// serve an answer made without the grant to a page that sent an origin): per route and per class of answer.
#[rstest]
#[case::no_origin(Method::GET, &[], (200, "Origin", None))]
#[case::empty_origin(Method::GET, &[("origin", "")], (200, "Origin", None))]
#[case::two_origins(Method::GET, &[ORIGIN, ("origin", "https://other.example")], (200, "Origin", Some("*")))]
#[case::wrong_method(Method::DELETE, &[], (404, "Origin", None))]
#[case::preflight_options(
    Method::OPTIONS,
    &[ORIGIN, ("access-control-request-method", "TRACE")],
    (200, "Origin", Some("*"))
)]
#[tokio::test]
async fn browser_policy_on_a_probe(
    #[values("/health", "/livez", "/readyz", "/startupz")] path: &str,
    #[case] method: Method,
    #[case] headers: Headers,
    #[case] (status, vary, allow_origin): (u16, &'static str, Option<&'static str>),
) {
    let rig = Box::pin(standard()).await;
    let mut request = rig.client.request(method, rig.url(path));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status().as_u16(), status);
    let got: Vec<_> = response
        .headers()
        .get_all("vary")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(got.join(", "), vary);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        allow_origin
    );
    rig.stop().await;
}

/// 200 and 304 of a bulk evaluation, without an origin.
#[rstest]
#[tokio::test]
async fn a_bulk_answer_varies_without_an_origin() {
    let rig = Box::pin(standard()).await;
    let key = word_of(super::TENANT);
    let first = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("x-api-key", &key)
        .header("content-type", "application/json")
        .body("{\"context\":{\"targetingKey\":\"u\"}}")
        .send()
        .await
        .unwrap();
    assert_eq!(first.status().as_u16(), 200);
    assert_eq!(first.headers().get("vary").unwrap(), FULL_VARY);
    let tag = first.headers().get("etag").unwrap().clone();
    let second = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("x-api-key", &key)
        .header("if-none-match", tag)
        .header("content-type", "application/json")
        .body("{\"context\":{\"targetingKey\":\"u\"}}")
        .send()
        .await
        .unwrap();
    assert_eq!(second.status().as_u16(), 304);
    assert_eq!(second.headers().get("vary").unwrap(), FULL_VARY);
    rig.stop().await;
}

/// The 304 by the tag of the inputs, as a browser of another origin reads it.
#[rstest]
#[tokio::test]
async fn a_bulk_304_exposes_its_tag_and_has_no_content_type() {
    let rig = Box::pin(standard()).await;
    let ask = || {
        rig.client
            .post(rig.url("/ofrep/v1/evaluate/flags"))
            .header("x-api-key", word_of(super::TENANT))
            .header("content-type", "application/json")
            .header("origin", "https://app.example")
            // a list that no dated flag is in
            .body("{\"context\":{\"semaphore\":{\"flagList\":[\"none\"]}}}")
    };
    let first = ask().send().await.unwrap();
    let tag = first.headers().get("etag").unwrap().clone();
    assert!(tag.to_str().unwrap().starts_with("\"in-"));
    let second = ask().header("if-none-match", &tag).send().await.unwrap();
    assert_eq!(second.status().as_u16(), 304);
    assert_eq!(second.headers().get("etag"), Some(&tag));
    let exposed = second.headers().get("access-control-expose-headers");
    assert_eq!(exposed.unwrap(), "etag,retry-after");
    assert!(second.headers().get("content-type").is_none());
    rig.stop().await;
}

#[rstest]
#[case::of_a_route("/ofrep/v1/evaluate/flags")]
#[case::of_an_unknown_path("/nope")]
#[tokio::test]
async fn a_head_404_has_no_content_type_and_no_body_length(#[case] path: &str) {
    let rig = Box::pin(standard()).await;
    let response = rig.client.head(rig.url(path)).send().await.unwrap();
    assert_eq!(response.status().as_u16(), 404);
    assert!(response.headers().get("content-type").is_none());
    assert_ne!(
        response
            .headers()
            .get("content-length")
            .map(reqwest::header::HeaderValue::as_bytes),
        Some(b"24".as_slice())
    );
    rig.stop().await;
}

#[rstest]
#[case::get_on_the_bulk_route(Method::GET, "/ofrep/v1/evaluate/flags")]
#[case::get_on_the_flag_route(Method::GET, "/ofrep/v1/evaluate/flags/some-flag")]
#[case::delete_on_health(Method::DELETE, "/health")]
#[case::put_on_readyz(Method::PUT, "/readyz")]
#[case::post_on_an_unknown_path(Method::POST, "/nope")]
#[tokio::test]
async fn a_wrong_method_is_a_404_without_allow(#[case] method: Method, #[case] path: &str) {
    let rig = Box::pin(standard()).await;
    let response = rig
        .client
        .request(method, rig.url(path))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 404);
    assert!(response.headers().get("allow").is_none());
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/json"
    );
    assert_eq!(
        response.text().await.unwrap(),
        "{\"message\":\"Not Found\"}\n"
    );
    rig.stop().await;
}

/// The ops router of `state`, served; what stops it and what ends then.
async fn serve_ops(
    state: semaffore_http::AppState,
) -> (String, oneshot::Sender<()>, JoinHandle<std::io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(serve(listener, ops_router(state), async move {
        let _ = stopped.await;
    }));
    (base, stop, task)
}

#[rstest]
#[case::health("/health", 200, "{\"initialized\":true}\n")]
#[case::livez("/livez", 200, "{\"live\":true}")]
#[case::unknown_path("/nope", 404, "{\"message\":\"Not Found\"}\n")]
#[case::no_evaluation("/ofrep/v1/evaluate/flags", 404, "{\"message\":\"Not Found\"}\n")]
#[tokio::test]
async fn ops_router_answers(#[case] path: &str, #[case] status: u16, #[case] body: &str) {
    let mut prepared = Rig::prepare(&super::standard_files(), "").await;
    prepared.loader.pass().await;
    let (ops, stop, task) = serve_ops(prepared.state).await;
    let response = reqwest::get(format!("{ops}{path}")).await.unwrap();
    assert_eq!(response.status().as_u16(), status);
    assert!(
        response
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
    assert_eq!(response.text().await.unwrap(), body);
    let _ = stop.send(());
    let _ = task.await;
}

#[rstest]
#[tokio::test]
async fn the_ops_port_serves_info_and_the_main_port_does_not() {
    let prepared = Rig::prepare(&super::standard_files(), "").await;
    let state = prepared.state.clone();
    // semaphore reports the file system's time to the nanosecond, trailing zeros cut (`time.RFC3339Nano`)
    let written = std::time::UNIX_EPOCH
        .checked_add(std::time::Duration::new(1_767_323_045, 123_456_700))
        .unwrap();
    for (name, _) in super::standard_files() {
        std::fs::File::options()
            .write(true)
            .open(prepared.dir.path().join(name))
            .unwrap()
            .set_modified(written)
            .unwrap();
    }
    let mut rig = prepared;
    rig.loader.pass().await;
    let main = rig.serve().await;
    let (ops, stop, task) = serve_ops(state).await;
    let client = reqwest::Client::new();
    // `/info`: the flag set names with the time they last changed, the lean shape of semaphore, no `Cache-Control`
    let info = client.get(format!("{ops}/info")).send().await.unwrap();
    assert_eq!(info.status().as_u16(), 200);
    assert!(info.headers().get("cache-control").is_none());
    let info: serde_json::Value = serde_json::from_str(&info.text().await.unwrap()).unwrap();
    assert_eq!(
        info["cacheRefresh"], "2026-01-02T03:04:05.1234567Z",
        "{info}"
    );
    assert!(
        info["flagsets"].as_object().is_some_and(|sets| !sets.is_empty()
            && sets.values().all(serde_json::Value::is_string)),
        "{info}"
    );
    // a page of another site is refused, also with a probe
    let refused = client
        .get(format!("{ops}/info"))
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 403);
    let same = client
        .get(format!("{ops}/info"))
        .header("sec-fetch-site", "same-origin")
        .send()
        .await
        .unwrap();
    assert_eq!(same.status().as_u16(), 200);
    // the main port serves no /info
    let on_main = client.get(main.url("/info")).send().await.unwrap();
    assert_eq!(on_main.status().as_u16(), 404);
    let _ = stop.send(());
    let _ = task.await;
    main.stop().await;
}

const ONE_API: &str = "    - {name: a, address: \"127.0.0.1:8001\"}\n";
const API_AND_OPS: &str = "    - {name: a, address: \"127.0.0.1:8001\"}\n    - {name: o, role: ops, address: \"127.0.0.1:8002\"}\n";

/// The bootstrap of a relay with these listeners.
fn listening(listeners: &str) -> String {
    format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n{listeners}"
    )
}

/// `want`: the address of the ops port, or what the refusal says.
#[rstest]
#[case::unix_socket(
    "version: 2\nserver:\n  unixSocketPath: /run/s\n".to_owned(),
    Err("server.unixSocketPath")
)]
#[case::two_api_listeners(
    listening(
        "    - {name: a, address: \"127.0.0.1:8001\"}\n    - {name: b, role: api, address: \"127.0.0.2:8002\"}\n"
    ),
    Err("the relay serves one api listener, server.listeners[0] is one")
)]
#[case::two_ops_listeners(
    listening(
        "    - {name: a, role: ops, address: \"127.0.0.1:8001\"}\n    - {name: b, role: ops, address: \"127.0.0.2:8002\"}\n"
    ),
    Err("the relay serves one ops listener, server.listeners[0] is one")
)]
#[case::ops_without_address(
    listening("    - {name: a, role: ops}\n"),
    Err("server.listeners[0].address: invalid value: expected host:port")
)]
#[case::an_api_and_an_ops_listener(listening(API_AND_OPS), Ok(Some("127.0.0.1:8002")))]
#[case::only_an_api_listener(listening(ONE_API), Ok(None))]
#[case::no_server_block(
    format!("version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}"),
    Ok(None)
)]
#[tokio::test]
async fn from_bootstrap_listeners(#[case] yaml: String, #[case] want: Result<Option<&str>, &str>) {
    let got = match semaffore_testhelpers::bootstrap(&yaml) {
        Err(error) => Err(error.to_string()),
        Ok(bootstrap) => from_bootstrap(&bootstrap, &|_| None)
            .await
            .map(|parts| parts.ops_address)
            .map_err(|error| error.to_string()),
    };
    match want {
        Ok(want) => assert_eq!(got, Ok(want.map(str::to_owned))),
        Err(want) => {
            let error = got.unwrap_err();
            assert!(error.contains(want), "{error}");
        }
    }
}
