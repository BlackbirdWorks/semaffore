//! Authentication of a request: port of `helper.ParseAPIKey` and `middleware.KeyAuth` (semaphore
//! `internal/relay/helper/request.go`, `internal/relay/api/middleware/key_auth.go`).
//!
//! The key comes from `X-API-Key`, else from the first `Authorization: Bearer <key>` value (the scheme is case
//! insensitive; blanks after the scheme's one space belong to the key). A bare `Authorization` value without a scheme is
//! never accepted. The header `X-API-Key` wins: a key that is refused is not tried again as a bearer token. A request
//! with no key at all gets the public flags when there are some.

use std::sync::Arc;

use axum::http::{HeaderMap, header};

use semaffore_core::state::{FlagSetState, Snapshot};

const X_API_KEY: &str = "x-api-key";
const BEARER: &str = "Bearer ";

/// Why a request is refused with 401.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// No key and no public flags.
    Missing,
    /// An `Authorization` header that holds no bearer token.
    Invalid,
    /// A key of `X-API-Key` that no flag set has.
    Key,
    /// A bearer token that no flag set has.
    Bearer,
}

impl Refusal {
    /// The `message` of the 401 body.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::Missing => "missing value in request header",
            Self::Invalid => "invalid value in request header",
            Self::Key => "Unauthorized",
            Self::Bearer => "authenticating the API key: code=401, message=invalid key",
        }
    }
}

/// The rule every candidate key obeys: not empty once spaces and tabs are trimmed, no control character.
fn is_key(candidate: &str) -> bool {
    !candidate.trim_matches([' ', '\t']).is_empty()
        && candidate.bytes().all(|b| b >= 0x20 && b != 0x7F)
}

fn bearer_token(value: &str) -> Option<&str> {
    let prefix = value.get(..BEARER.len())?;
    if !prefix.eq_ignore_ascii_case(BEARER) {
        return None;
    }
    let token = value.get(BEARER.len()..)?;
    is_key(token).then_some(token)
}

/// The flag set a request is allowed to read.
///
/// The relay always requires a key where no flag set is public (semaphore:
/// `APIKeys.AuthenticationEnabled` is true for a relay of flag sets): a relay that serves nothing, or whose sets were
/// all refused, answers 401 like a wrong key does, and a key that no served flag set has is refused even when a public
/// flag set exists. The value is `Some` whenever the request is allowed.
///
/// # Errors
/// [`Refusal`] when the request is not allowed.
pub fn authenticate(
    snapshot: &Snapshot,
    headers: &HeaderMap,
) -> Result<Option<Arc<FlagSetState>>, Refusal> {
    let x_api_key = headers
        .get(X_API_KEY)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if is_key(x_api_key) {
        return snapshot.resolve(x_api_key).map(Some).ok_or(Refusal::Key);
    }
    let authorization: Vec<&str> = headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .map(|v| v.to_str().unwrap_or_default())
        .collect();
    if let Some(token) = authorization.iter().find_map(|v| bearer_token(v)) {
        return snapshot.resolve(token).map(Some).ok_or(Refusal::Bearer);
    }
    if authorization.is_empty() {
        return snapshot.public().map(Some).ok_or(Refusal::Missing);
    }
    Err(Refusal::Invalid)
}

/// Whether the request carries a credential in a header.
#[must_use]
pub fn carries_credential(headers: &HeaderMap) -> bool {
    headers.contains_key(X_API_KEY) || headers.contains_key(header::AUTHORIZATION)
}
