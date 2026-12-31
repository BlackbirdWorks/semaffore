//! Which names may go on a span (Go `pkgs/spanattr`): the lists of `observability.tracing.spanAttributes` and of the
//! `spanAttributes` block of a flag are checked against the same rules.

use thiserror::Error;

/// Headers whose value is a credential: they never go on a span.
const CREDENTIAL_HEADERS: [&str; 16] = [
    "authorization",
    "cookie",
    "proxy-authorization",
    "set-cookie",
    "x-access-token",
    "x-amz-security-token",
    "x-amzn-oidc-data",
    "x-api-key",
    "x-auth-token",
    "x-csrf-token",
    "x-forwarded-authorization",
    "x-goog-iam-authorization-token",
    "x-jwt-assertion",
    "x-original-authorization",
    "x-vault-token",
    "x-xsrf-token",
];

/// Why a header name can not go on a span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SpanHeaderError {
    /// Empty.
    #[error("not a header name: empty")]
    Empty,
    /// It holds a `*`.
    #[error("not a header name: wildcards are not allowed")]
    Wildcard,
    /// It is not an HTTP token.
    #[error("not a header name: it has characters that an HTTP header name can not have")]
    NotToken,
    /// It carries a credential.
    #[error("header is refused, it carries credentials")]
    Credential,
    /// The operator refuses it.
    #[error("header is refused by the operator (spanAttributes.refusedHeaders)")]
    Operator,
}

/// Whether a name is a header name (an HTTP token, no wildcard); the refused names are not looked at.
///
/// # Errors
/// [`SpanHeaderError::Empty`], [`SpanHeaderError::Wildcard`] or [`SpanHeaderError::NotToken`].
pub fn check_header_name(name: &str) -> Result<(), SpanHeaderError> {
    if name.is_empty() {
        return Err(SpanHeaderError::Empty);
    }
    if name.contains('*') {
        return Err(SpanHeaderError::Wildcard);
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    {
        return Err(SpanHeaderError::NotToken);
    }
    Ok(())
}

/// Whether a request header may go on a span, `refused` being the names that the operator refuses (any case).
///
/// # Errors
/// What [`check_header_name`] refuses, [`SpanHeaderError::Credential`] or [`SpanHeaderError::Operator`].
///
/// ```
/// use semaffore_config::{SpanHeaderError, check_span_header};
///
/// assert_eq!(check_span_header("X-Tenant", &[]), Ok(()));
/// assert_eq!(check_span_header("Cookie", &[]), Err(SpanHeaderError::Credential));
/// ```
pub fn check_span_header(name: &str, refused: &[String]) -> Result<(), SpanHeaderError> {
    check_header_name(name)?;
    if CREDENTIAL_HEADERS
        .iter()
        .any(|known| known.eq_ignore_ascii_case(name))
    {
        return Err(SpanHeaderError::Credential);
    }
    if refused.iter().any(|known| known.eq_ignore_ascii_case(name)) {
        return Err(SpanHeaderError::Operator);
    }
    Ok(())
}

/// The rules of the bootstrap's own list: [`check_span_header`], and no header that sends a tag back, which can be
/// derived from the API key. A flag that names it is served all the same, as in semaphore, and the header is left out
/// of the spans.
pub(crate) fn check_bootstrap_header(
    name: &str,
    refused: &[String],
) -> Result<(), SpanHeaderError> {
    check_span_header(name, refused)?;
    if name.eq_ignore_ascii_case("if-none-match") {
        return Err(SpanHeaderError::Credential);
    }
    Ok(())
}
