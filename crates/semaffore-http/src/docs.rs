//! The `OpenAPI` document of the ops port and its Swagger page (semaphore `huma.go`, `docs_policy.go`). The document is
//! derived from the handlers and the types they serialize; the page's files are embedded in the binary.

use std::borrow::Cow;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, RawQuery};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get};
use semaffore_config::PublicUrl;
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::openapi::{OpenApi, Server};
use utoipa_swagger_ui::Config;

/// The path of the document, as semaphore has it.
const DOCUMENT: &str = "/swagger/openapi.json";
/// The path of the page, as semaphore has it.
const PAGE: &str = "/swagger/index.html";
/// The routes that add the slash, send to the page and serve the files of the page.
const NO_SLASH: &str = "/swagger";
const SLASH: &str = "/swagger/";
const ASSET: &str = "/swagger/{name}";

/// What the ops port serves when `server.ops.swagger.enabled` is true.
///
/// # Examples
///
/// ```
/// use semaffore_config::PublicUrl;
/// use semaffore_http::{ApiDocs, Settings, api_document};
///
/// let public_url = PublicUrl::new("https://flags.example.com").ok();
/// let docs = ApiDocs { public_url, ..ApiDocs::default() };
/// let document = api_document(&Settings { api_docs: Some(docs), ..Settings::default() });
///
/// let bulk = &document.paths.paths["/ofrep/v1/evaluate/flags"];
/// let servers = bulk.post.as_ref().and_then(|post| post.servers.as_deref()).unwrap_or_default();
/// assert_eq!(servers.iter().map(|server| server.url.as_str()).collect::<Vec<_>>(), ["https://flags.example.com"]);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApiDocs {
    /// `server.ops.swagger.publicUrl`: as written, the server of the client routes in the document; its origin, what the
    /// page may call next to its own.
    pub public_url: Option<PublicUrl>,
    /// Where the main listener listens (`port 1031`), which the document names when there is no public URL.
    pub listener: String,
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
                "An API key of the flag set, sent as `Authorization: Bearer <API key>`",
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
        .public_url
        .as_ref()
        .map_or_else(String::new, |url| format!(" {}", url.origin()));
    HeaderValue::from_str(&format!(
        "default-src 'none'; base-uri 'none'; connect-src 'self'{public}; form-action 'none'; \
         frame-ancestors 'none'; img-src 'self' data:; sandbox allow-same-origin allow-scripts allow-popups \
         allow-popups-to-escape-sandbox allow-forms allow-downloads; script-src 'self'; style-src 'self'"
    ))
    .ok()
}

/// The answer to `/swagger`: semaphore's router adds the slash with a 307 that keeps the query.
async fn add_slash(RawQuery(query): RawQuery) -> Response {
    let to = query.filter(|query| !query.is_empty()).map_or_else(
        || "/swagger/".to_owned(),
        |query| format!("/swagger/?{query}"),
    );
    (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, to)]).into_response()
}

/// The answer to `/swagger/`: semaphore sends the client to the page with a 302.
async fn to_page() -> Response {
    (StatusCode::FOUND, [(header::LOCATION, PAGE)]).into_response()
}

/// A file of the Swagger UI, or 404.
fn asset(path: &str, config: &Arc<Config<'static>>, csp: &HeaderValue) -> Response {
    let Ok(Some(file)) = utoipa_swagger_ui::serve(path, Arc::clone(config)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let page = file.content_type.starts_with("text/html");
    // a file of the binary is sent as it lies there; only the one with the settings written into it is made anew
    let body = match file.bytes {
        Cow::Borrowed(bytes) => Bytes::from_static(bytes),
        Cow::Owned(bytes) => Bytes::from(bytes),
    };
    let mut response = body.into_response();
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
    /// The route of the files of the page.
    pub(crate) const ASSET_ROUTE: &'static str = ASSET;

    /// The route of `method` and `path` that [`ApiDocs::routes`] answers, as the access log names it: one name for all
    /// the files of the page.
    pub(crate) fn route_name(method: &Method, path: &str) -> Option<&'static str> {
        if method != Method::GET && method != Method::HEAD {
            return None;
        }
        [DOCUMENT, NO_SLASH, SLASH]
            .into_iter()
            .find(|route| *route == path)
            .or_else(|| {
                path.strip_prefix(SLASH)
                    .filter(|name| !name.is_empty() && !name.contains('/'))
                    .map(|_| ASSET)
            })
    }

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
                    operation.servers = Some(vec![Server::new(url.as_str())]);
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
        let file = move |Path(name): Path<String>| {
            let response = asset(&name, &config, &csp);
            async move { response }
        };
        vec![
            (DOCUMENT, get(served)),
            (NO_SLASH, get(add_slash)),
            (SLASH, get(to_page)),
            (ASSET, get(file)),
        ]
    }
}
