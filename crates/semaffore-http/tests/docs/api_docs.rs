//! The `OpenAPI` document and the Swagger page of the ops port (`server.ops.swagger`).

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header;
use axum::response::Response;
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_config::PublicUrl;
use semaffore_core::{InProcess, Monotonic, Registry, Status};
use semaffore_http::{
    ApiDocs, AppState, Broadcaster, Settings, SseSettings, WsSettings, ops_router, router,
};
use semaffore_stream::hub::Hub;
use semaffore_stream::limiter::{Caps, Limiter};
use semaffore_testhelpers::FixedClock;
use tower::ServiceExt as _;

const PATHS: [&str; 4] = [
    "/swagger/openapi.json",
    "/swagger/index.html",
    "/swagger/",
    "/swagger/swagger-ui-bundle.js",
];

fn state(api_docs: Option<ApiDocs>) -> AppState {
    AppState {
        registry: Arc::new(Registry::default()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings {
            api_docs,
            ..Settings::default()
        }),
    }
}

async fn get(state: AppState, path: &str) -> Response {
    let request = Request::get(path).body(Body::empty()).expect("request");
    ops_router(state).oneshot(request).await.expect("answer")
}

async fn text(response: Response) -> String {
    let body = response.into_body().collect().await.expect("body");
    String::from_utf8(body.to_bytes().to_vec()).expect("text")
}

/// The paths that a router holds, as its `Debug` text lists them: axum has no other list.
fn routed(router: &impl std::fmt::Debug) -> BTreeSet<String> {
    format!("{router:?}")
        .split('"')
        // the root and the wildcard are those of the router's own fallback
        .filter(|part| part.starts_with('/') && *part != "/" && !part.contains("__private"))
        .map(str::to_owned)
        .collect()
}

/// A route added without `#[utoipa::path]` is in the router and not in the document.
#[rstest]
#[case::a_version("v1")]
#[case::no_version("")]
fn ops_api(#[case] version: &str) {
    let (routes, document) = semaffore_http::ops_api(version);
    assert_eq!(document.info.version, version);
    let documented: BTreeSet<String> = document.paths.paths.keys().cloned().collect();

    assert_eq!(routed(&routes), documented);
    assert_eq!(
        documented,
        ["/health", "/info", "/livez", "/readyz", "/startupz"]
            .map(str::to_owned)
            .into()
    );
}

#[rstest]
#[tokio::test]
async fn the_served_document_is_openapi() {
    let response = get(state(Some(ApiDocs::default())), "/swagger/openapi.json").await;
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = text(response).await;

    let served: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(served["openapi"], "3.1.0");
    assert_eq!(served["info"]["version"], Settings::default().version);
    let settings = Settings {
        api_docs: Some(ApiDocs::default()),
        ..Settings::default()
    };
    let derived = serde_json::to_value(semaffore_http::api_document(&settings)).expect("json");
    assert_eq!(served, derived);
    let schemas = served["components"]["schemas"]
        .as_object()
        .expect("schemas");
    let dangling: Vec<&str> = body
        .split("\"#/components/schemas/")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .filter(|name| !schemas.contains_key(*name))
        .collect();
    assert_eq!(dangling, Vec::<&str>::new());
}

#[rstest]
#[tokio::test]
async fn ops_port_off(#[values(0, 1, 2, 3, 4)] path: usize) {
    let response = get(state(None), NEVER_ON_MAIN[path]).await;

    assert_eq!(response.status().as_u16(), 404);
}

/// The status and the `Location` of the answer of the ops port with the API docs on.
async fn asked(method: &str, path: &str) -> (u16, Option<String>) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .expect("request");
    let router = ops_router(state(Some(ApiDocs::default())));
    let response = router.oneshot(request).await.expect("answer");
    let sent = response.headers().get(header::LOCATION);
    let location = sent
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    (response.status().as_u16(), location)
}

/// Semaphore's page and its two redirects (`routes.go`, the fixtures `notfound_swagger_dir` and `swagger_dir_slash`).
#[rstest]
#[case::no_slash("GET", "/swagger", 307, Some("/swagger/"))]
#[case::no_slash_with_a_query("GET", "/swagger?a=1", 307, Some("/swagger/?a=1"))]
#[case::no_slash_head("HEAD", "/swagger", 307, Some("/swagger/"))]
#[case::no_slash_post("POST", "/swagger", 404, None)]
#[tokio::test]
async fn get_swagger(
    #[case] method: &str,
    #[case] path: &str,
    #[case] status: u16,
    #[case] location: Option<&str>,
) {
    let want = (status, location.map(str::to_owned));
    assert_eq!(asked(method, path).await, want);
}

#[rstest]
#[case::slash("GET", "/swagger/", 302, Some("/swagger/index.html"))]
#[case::slash_with_a_query("GET", "/swagger/?a=1", 302, Some("/swagger/index.html"))]
#[case::slash_post("POST", "/swagger/", 404, None)]
#[tokio::test]
async fn get_swagger_slash(
    #[case] method: &str,
    #[case] path: &str,
    #[case] status: u16,
    #[case] location: Option<&str>,
) {
    let want = (status, location.map(str::to_owned));
    assert_eq!(asked(method, path).await, want);
}

#[tokio::test]
async fn get_swagger_index_html() {
    assert_eq!(asked("GET", "/swagger/index.html").await, (200, None));
}

#[tokio::test]
async fn get_swagger_openapi_json() {
    assert_eq!(asked("GET", "/swagger/openapi.json").await, (200, None));
}

/// The other files of the page, by name.
#[rstest]
#[case::script("/swagger/swagger-ui-bundle.js", 200)]
#[case::no_such_file("/swagger/nope.css", 404)]
#[tokio::test]
async fn get_swagger_name(#[case] path: &str, #[case] status: u16) {
    assert_eq!(asked("GET", path).await, (status, None));
}

/// A file of the page is sent from the binary as it is: two answers hold the same bytes, not two copies of them.
#[rstest]
#[case::script("/swagger/swagger-ui-bundle.js", "text/javascript")]
#[case::style("/swagger/swagger-ui.css", "text/css")]
#[case::page("/swagger/index.html", "text/html")]
#[tokio::test]
async fn a_file_of_the_page_is_not_copied(#[case] path: &str, #[case] kind: &str) {
    let router = ops_router(state(Some(ApiDocs::default())));
    let mut bodies = Vec::new();
    for _ in 0..2 {
        let request = Request::get(path).body(Body::empty()).expect("request");
        let response = router.clone().oneshot(request).await.expect("answer");
        assert_eq!(response.status().as_u16(), 200);
        assert_eq!(response.headers()[header::CONTENT_TYPE], kind);
        let body = response.into_body().collect().await.expect("body");
        bodies.push(body.to_bytes());
    }

    assert!(!bodies[0].is_empty());
    assert_eq!(bodies[0], bodies[1]);
    assert_eq!(bodies[0].as_ptr(), bodies[1].as_ptr());
}

/// The three configurations that change the routes of the main port.
#[derive(Clone, Copy)]
enum Mode {
    Default,
    Streams,
    InProcess,
}

fn settings(mode: Mode, api_docs: Option<ApiDocs>) -> Settings {
    let mut settings = Settings {
        api_docs,
        ..Settings::default()
    };
    match mode {
        Mode::Default => {}
        Mode::Streams => {
            settings.streams = Some(Arc::new(Limiter::new(
                Caps::default(),
                Arc::new(Monotonic::start()),
                Box::new(|| 0.0),
            )));
            settings.sse = Some(SseSettings {
                hub: Arc::new(Hub::default()),
                debug: false,
            });
            settings.ws = Some(WsSettings {
                broadcaster: Arc::new(Broadcaster::default()),
                allowed_origins: Vec::new(),
                debug: false,
            });
        }
        Mode::InProcess => settings.in_process = Some(Arc::new(InProcess::default())),
    }
    settings
}

/// The paths of the document and the page, and spellings of them that a router could take for them.
const NEVER_ON_MAIN: [&str; 12] = [
    PATHS[0],
    PATHS[1],
    PATHS[2],
    PATHS[3],
    "/swagger",
    "/swagger/openapi.json/",
    "//swagger//openapi.json",
    "/Swagger/openapi.json",
    "/SWAGGER/INDEX.HTML",
    "/swagger/../swagger/index.html",
    "/swagger-ui/index.html",
    "/openapi.json",
];

#[rstest]
#[tokio::test]
async fn main_port(
    #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)] path: usize,
    #[values(false, true)] enabled: bool,
    #[values(Mode::Default, Mode::Streams, Mode::InProcess)] mode: Mode,
) {
    let state = AppState {
        settings: Arc::new(settings(mode, enabled.then(ApiDocs::default))),
        ..state(None)
    };
    let request = Request::get(NEVER_ON_MAIN[path])
        .body(Body::empty())
        .expect("request");

    let response = router(state).oneshot(request).await.expect("answer");

    assert_eq!(response.status().as_u16(), 404);
}

const OPS: [&str; 5] = ["/health", "/info", "/livez", "/readyz", "/startupz"];
const ALWAYS: [&str; 6] = [
    "/health",
    "/livez",
    "/ofrep/v1/evaluate/flags",
    "/ofrep/v1/evaluate/flags/{flagKey}",
    "/readyz",
    "/startupz",
];
const STREAMS: [&str; 2] = ["/stream/v1/sse/flag/change", "/stream/v1/ws/flag/change"];
const IN_PROCESS: [&str; 3] = [
    "/v1/data/collector",
    "/v1/flag/change",
    "/v1/flag/configuration",
];

fn set_of(lists: &[&[&str]]) -> BTreeSet<String> {
    lists.concat().into_iter().map(str::to_owned).collect()
}

#[rstest]
#[case::default(false, false, &[])]
#[case::streams(false, true, &STREAMS)]
#[case::in_process(true, false, &IN_PROCESS)]
fn main_api(#[case] in_process: bool, #[case] streams: bool, #[case] more: &[&str]) {
    let (routes, document) = semaffore_http::main_api(in_process, streams, streams);
    let documented: BTreeSet<String> = document.paths.paths.keys().cloned().collect();

    assert_eq!(routed(&routes), documented);
    assert_eq!(documented, set_of(&[&ALWAYS, more]));
}

#[rstest]
#[case::default(Mode::Default, &[])]
#[case::streams(Mode::Streams, &STREAMS)]
#[case::in_process(Mode::InProcess, &IN_PROCESS)]
fn api_document_ops_routes(#[case] mode: Mode, #[case] more: &[&str]) {
    let document = semaffore_http::api_document(&settings(mode, Some(ApiDocs::default())));

    let documented: BTreeSet<String> = document.paths.paths.keys().cloned().collect();

    assert_eq!(documented, set_of(&[&OPS, &ALWAYS, more]));
}

#[rstest]
#[case::public_url(
    Some("https://flags.example.com/base"),
    r#"[{"url":"https://flags.example.com/base"}]"#,
    false
)]
#[case::main_listener(None, "null", true)]
fn api_document(#[case] public_url: Option<&str>, #[case] servers: &str, #[case] described: bool) {
    let docs = ApiDocs {
        public_url: public_url.map(|url| PublicUrl::new(url).expect("a public URL")),
        listener: "port 1031".to_owned(),
    };

    let document = serde_json::to_value(semaffore_http::api_document(&settings(
        Mode::InProcess,
        Some(docs),
    )))
    .expect("json");

    let client = &document["paths"]["/ofrep/v1/evaluate/flags"]["post"];
    assert_eq!(client["servers"].to_string(), servers);
    let said = client["description"].as_str().unwrap_or_default();
    assert_eq!(
        said.contains("Served by the main listener (port 1031), not by the ops listener."),
        described,
        "{said}"
    );
    // a route of both ports is the one of the ops port
    let ops = &document["paths"]["/health"]["get"];
    assert_eq!(ops["servers"], serde_json::Value::Null);
    assert!(!ops.to_string().contains("main listener"), "{ops}");
}

#[rstest]
#[case::own_origin(None, "connect-src 'self';")]
#[case::public_url(
    Some("https://flags.example.com"),
    "connect-src 'self' https://flags.example.com;"
)]
#[case::the_origin_of_a_url_with_a_path(
    Some("https://Flags.Example.com:8443/base"),
    "connect-src 'self' https://flags.example.com:8443;"
)]
#[tokio::test]
async fn the_page_policy(#[case] public_url: Option<&str>, #[case] want: &str) {
    let docs = ApiDocs {
        public_url: public_url.map(|url| PublicUrl::new(url).expect("a public URL")),
        ..ApiDocs::default()
    };

    let response = get(state(Some(docs)), "/swagger/index.html").await;

    let policy = response.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .expect("text")
        .to_owned();
    assert!(policy.contains(want), "{policy}");
    assert!(!policy.contains("unsafe-"), "{policy}");
    let page = text(response).await;
    // every script and style is a file of the relay: the policy allows no other
    assert!(
        !page.contains("http://") && !page.contains("https://"),
        "{page}"
    );
    assert_eq!(
        page.matches("<script").count(),
        page.matches("<script src=\"./").count()
    );
    assert!(!page.contains("<style"), "{page}");
}

#[rstest]
#[tokio::test]
async fn the_page_loads_the_document_and_no_validator() {
    let docs = Some(ApiDocs::default());

    let script = text(get(state(docs), "/swagger/swagger-initializer.js").await).await;

    assert!(script.contains("\"url\": \"openapi.json\""), "{script}");
    assert!(script.contains("\"validatorUrl\": \"none\""), "{script}");
}

#[rstest]
fn the_websocket_route_lists_its_statuses() {
    let (_, document) = semaffore_http::main_api(false, false, true);

    let document = serde_json::to_value(document).expect("json");
    let answers = &document["paths"]["/stream/v1/ws/flag/change"]["get"]["responses"];

    let listed: Vec<&String> = answers.as_object().expect("responses").keys().collect();
    assert_eq!(listed, ["101", "400", "401", "403", "405", "426", "503"]);
}
