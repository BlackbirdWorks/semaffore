//! The `OpenAPI` document of the ops port and its Swagger page (semaphore `huma.go`, `docs_policy.go`). The document is
//! derived from the handlers and the types they serialize; the page's files are embedded in the binary.

#![expect(
    clippy::redundant_pub_crate,
    reason = "items of the OpenAPI annotations: `unreachable_pub` refuses a plain `pub` here"
)]

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get};
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::openapi::{OpenApi, Server};
use utoipa_swagger_ui::Config;

/// The path of the document, as semaphore has it.
const DOCUMENT: &str = "/swagger/openapi.json";

/// What the ops port serves when `server.ops.swagger.enabled` is true.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApiDocs {
    /// `server.ops.swagger.publicUrl` as it is written: the server of the client routes in the document.
    pub public_url: Option<String>,
    /// Where the main listener listens (`port 1031`), which the document names when there is no public URL.
    pub listener: String,
    /// The origin of `server.ops.swagger.publicUrl`, which the page may call next to its own.
    pub public_origin: Option<String>,
}

/// The group of the OFREP routes, as semaphore names it.
pub(crate) const OFREP_TAG: &str = "OpenFeature Remote Evaluation Protocol (OFREP)";
/// The group of the routes of the in-process providers.
pub(crate) const EVALUATION_TAG: &str = "Semaphore Evaluation API";
/// The group of the streams of changes.
pub(crate) const STREAM_TAG: &str = "Semaphore Evaluation Stream API";

/// The body of a refused or failed request.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[schema(as = errorMessage)]
pub(crate) struct Refused {
    message: String,
}

/// The ways a request carries its key, under the names semaphore gives them. No key is in the document.
fn security_schemes() -> [(&'static str, SecurityScheme); 4] {
    let header = |name, text| {
        SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::with_description(name, text)))
    };
    [
        (
            "ApiKeyAuth",
            header(
                "Authorization",
                "An API key of the flag set as authorization key",
            ),
        ),
        (
            "XApiKeyAuth",
            header("X-API-Key", "An API key of the flag set"),
        ),
        (
            "ApiKeyQueryAuth",
            SecurityScheme::ApiKey(ApiKey::Query(ApiKeyValue::with_description(
                "apiKey",
                "The API key of the flag set in the query, as the streams take it. The URL with the key is \
                 sensitive and must not be logged.",
            ))),
        ),
        (
            "BearerAuth",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .description(Some("The API key of the flag set as a bearer token"))
                    .build(),
            ),
        ),
    ]
}

/// The policy of the page: its own files, and requests to its own origin and the public one alone.
fn policy(docs: &ApiDocs) -> Option<HeaderValue> {
    let public = docs
        .public_origin
        .as_ref()
        .map_or_else(String::new, |origin| format!(" {origin}"));
    HeaderValue::from_str(&format!(
        "default-src 'none'; base-uri 'none'; connect-src 'self'{public}; form-action 'none'; \
         frame-ancestors 'none'; img-src 'self' data:; sandbox allow-same-origin allow-scripts allow-popups \
         allow-popups-to-escape-sandbox allow-forms allow-downloads; script-src 'self'; style-src 'self'"
    ))
    .ok()
}

/// A file of the Swagger UI, or 404.
fn asset(path: &str, config: &Arc<Config<'static>>, csp: &HeaderValue) -> Response {
    let Ok(Some(file)) = utoipa_swagger_ui::serve(path, Arc::clone(config)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let page = file.content_type.starts_with("text/html");
    let mut response = Bytes::from(file.bytes.into_owned()).into_response();
    let headers = response.headers_mut();
    if let Ok(kind) = HeaderValue::from_str(&file.content_type) {
        headers.insert(header::CONTENT_TYPE, kind);
    }
    if page {
        headers.insert(header::CONTENT_SECURITY_POLICY, csp.clone());
    }
    response
}

impl ApiDocs {
    /// Add the routes of the main port to the document of the ops port (semaphore `locateOperations`): each operation
    /// names the public URL as its server, or the main listener in its description. The paths that the ops port serves
    /// too are left as they are.
    pub(crate) fn add_client_routes(&self, document: &mut OpenApi, client: OpenApi) {
        for (path, mut item) in client.paths.paths {
            if document.paths.paths.contains_key(&path) {
                continue;
            }
            for operation in [&mut item.get, &mut item.post].into_iter().flatten() {
                if let Some(url) = &self.public_url {
                    operation.servers = Some(vec![Server::new(url.clone())]);
                } else {
                    let said = operation.description.take().unwrap_or_default();
                    let served = format!(
                        "Served by the main listener ({}), not by the ops listener.",
                        self.listener
                    );
                    operation.description = Some(format!("{said}\n\n{served}").trim().to_owned());
                }
            }
            document.paths.paths.insert(path, item);
        }
        let components = document.components.get_or_insert_default();
        for (name, schema) in client.components.unwrap_or_default().schemas {
            components.schemas.entry(name).or_insert(schema);
        }
        for (name, scheme) in security_schemes() {
            components.add_security_scheme(name, scheme);
        }
    }

    /// The routes of the document and of the page. A document or a policy that can not be written is not served.
    pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
        &self,
        document: &OpenApi,
    ) -> Vec<(&'static str, MethodRouter<S>)> {
        let (Ok(text), Some(csp)) = (serde_json::to_vec(document), policy(self)) else {
            tracing::error!("the API document can not be written and is not served");
            return Vec::new();
        };
        let text = Bytes::from(text);
        // relative, so that the page works behind a path prefix; no call to the online validator
        let config = Arc::new(Config::from("openapi.json").validator_url("none"));
        let served = move || {
            let text = text.clone();
            async move { ([(header::CONTENT_TYPE, "application/json")], text) }
        };
        let index = {
            let (config, csp) = (Arc::clone(&config), csp.clone());
            move || {
                let response = asset("index.html", &config, &csp);
                async move { response }
            }
        };
        let file = move |Path(name): Path<String>| {
            let response = asset(&name, &config, &csp);
            async move { response }
        };
        vec![
            (DOCUMENT, get(served)),
            ("/swagger/", get(index)),
            ("/swagger/{name}", get(file)),
        ]
    }
}
