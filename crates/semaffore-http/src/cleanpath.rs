//! The path cleaning ahead of the router on both listeners (semaphore `cleanpath.Handler`): repeated slashes collapse,
//! `.` and `..` segments (their dots escaped or not) are resolved, a trailing slash stays.

use std::borrow::Cow;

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
    let mut prev = b'/';
    let mut needs_segment_check = false;
    for byte in rest.bytes() {
        if byte == b'/' && prev == b'/' {
            return false;
        }
        if matches!(byte, b'.' | b'%') {
            needs_segment_check = true;
            break;
        }
        prev = byte;
    }
    if !needs_segment_check {
        return true;
    }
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
/// use semaffore_http::clean_path;
///
/// assert_eq!(clean_path("//ofrep/./v1/x/%2E%2e/evaluate/"), "/ofrep/v1/evaluate/");
/// assert_eq!(clean_path("/a%2F..%2Fb"), "/a%2F..%2Fb");
/// assert_eq!(clean_path("/a/b/.."), "/a");
/// ```
#[must_use]
pub fn clean_path(path: &str) -> Cow<'_, str> {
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
