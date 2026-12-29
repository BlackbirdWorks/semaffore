//! The `OpenAPI` document and the Swagger page of the ops port (`server.ops.swagger`).

#![cfg(test)]

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header;
use axum::response::Response;
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_core::{Registry, Status};
use semaffore_http::{ApiDocs, AppState, Settings, ops_api, ops_router, router};
use semaffore_testhelpers::FixedClock;
use tower::ServiceExt as _;
use utoipa::openapi::OpenApi;

const PATHS: [&str; 4] = [
    "/swagger/openapi.json",
    "/swagger/index.html",
    "/swagger/",
    "/swagger/swagger-ui-bundle.js",
];

fn state(api_docs: Option<ApiDocs>) -> AppState {
    AppState {
        registry: Arc::new(Registry::new()),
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
fn the_document_lists_every_ops_route_and_nothing_else() {
    let (routes, document) = ops_api("v1");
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

    let document: OpenApi = serde_json::from_str(&body).expect("an OpenAPI document");

    assert_eq!(document.info.version, Settings::default().version);
    let served: serde_json::Value = serde_json::from_str(&body).expect("json");
    let derived = serde_json::to_value(ops_api(&Settings::default().version).1).expect("json");
    assert_eq!(served, derived);
    let schemas = &document.components.expect("components").schemas;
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
async fn ops_port_off(#[values(0, 1, 2, 3)] path: usize) {
    let response = get(state(None), PATHS[path]).await;

    assert_eq!(response.status().as_u16(), 404);
}

#[rstest]
#[tokio::test]
async fn ops_port_on(#[values(0, 1, 2, 3)] path: usize) {
    let response = get(state(Some(ApiDocs::default())), PATHS[path]).await;

    assert_eq!(response.status().as_u16(), 200);
}

#[rstest]
#[tokio::test]
async fn main_port(#[values(0, 1, 2, 3)] path: usize, #[values(false, true)] enabled: bool) {
    let docs = enabled.then(ApiDocs::default);
    let request = Request::get(PATHS[path])
        .body(Body::empty())
        .expect("request");

    let response = router(state(docs)).oneshot(request).await.expect("answer");

    assert_eq!(response.status().as_u16(), 404);
}

#[rstest]
#[case::own_origin(None, "connect-src 'self';")]
#[case::public_url(
    Some("https://flags.example.com"),
    "connect-src 'self' https://flags.example.com;"
)]
#[tokio::test]
async fn the_page_policy(#[case] origin: Option<&str>, #[case] want: &str) {
    let docs = ApiDocs {
        public_origin: origin.map(str::to_owned),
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
