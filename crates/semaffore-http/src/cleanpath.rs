//! The path cleaning ahead of the router on both listeners (semaphore `cleanpath.Handler`): repeated slashes collapse,
//! `.` and `..` segments (their dots escaped or not) are resolved, a trailing slash stays.

use std::borrow::Cow;

use axum::extract::Request;
use axum::http::uri::PathAndQuery;
use axum::http::{Method, Uri};

fn is_dot(segment: &str) -> bool {
    segment == "." || segment.eq_ignore_ascii_case("%2e")
}

fn is_dot_dot(segment: &str) -> bool {
    ["..", ".%2e", "%2e.", "%2e%2e"]
        .iter()
        .any(|form| segment.eq_ignore_ascii_case(form))
}

/// Whether the path needs no change: one scan, nothing built (Go `isClean`). A target that is no path (`*`) is left as
/// it is.
fn is_clean(path: &str) -> bool {
    let Some(rest) = path.strip_prefix('/') else {
        return true;
    };
    let mut segments = rest.split('/').peekable();
    while let Some(segment) = segments.next() {
        let doubled = segment.is_empty() && segments.peek().is_some();
        if doubled || is_dot(segment) || is_dot_dot(segment) {
            return false;
        }
    }
    true
}

/// The cleaned form of an escaped path (Go `cleanpath.Clean` with `KeepSlash`).
///
/// ```
/// use semaffore_http::cleanpath::clean;
///
/// assert_eq!(clean("//ofrep/./v1/x/%2E%2e/evaluate/"), "/ofrep/v1/evaluate/");
/// assert_eq!(clean("/a%2F..%2Fb"), "/a%2F..%2Fb");
/// assert_eq!(clean("/a/b/.."), "/a");
/// ```
#[must_use]
pub fn clean(path: &str) -> Cow<'_, str> {
    if is_clean(path) {
        return Cow::Borrowed(path);
    }
    let mut kept = Vec::new();
    for segment in path.split('/') {
        if is_dot_dot(segment) {
            kept.pop();
        } else if !segment.is_empty() && !is_dot(segment) {
            kept.push(segment);
        }
    }
    let mut cleaned = format!("/{}", kept.join("/"));
    if path.ends_with('/') && !kept.is_empty() {
        cleaned.push('/');
    }
    Cow::Owned(cleaned)
}

/// Give the request the cleaned path, the query as it was, so that everything behind sees one path.
///
/// ```
/// use axum::body::Body;
/// use axum::extract::Request;
/// use semaffore_http::cleanpath::rewrite;
///
/// let mut request = Request::new(Body::empty());
/// *request.uri_mut() = "http://relay//info/.?x=1".parse().expect("uri");
/// rewrite(&mut request);
/// assert_eq!(request.uri(), "http://relay/info?x=1");
/// ```
pub fn rewrite(request: &mut Request) {
    if request.method() == Method::CONNECT {
        return;
    }
    let Cow::Owned(mut target) = clean(request.uri().path()) else {
        return;
    };
    if let Some(query) = request.uri().query() {
        target.push('?');
        target.push_str(query);
    }
    // the segments are the ones of a parsed path, so it parses again
    let Ok(path_and_query) = PathAndQuery::try_from(target) else {
        return;
    };
    let mut parts = request.uri().clone().into_parts();
    parts.path_and_query = Some(path_and_query);
    if let Ok(uri) = Uri::from_parts(parts) {
        *request.uri_mut() = uri;
    }
}
