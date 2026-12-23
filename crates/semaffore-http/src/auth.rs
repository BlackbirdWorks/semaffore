//! Authentication of a request: port of `helper.ParseAPIKey` and `middleware.KeyAuth` (semaphore
//! `internal/relay/helper/request.go`, `internal/relay/api/middleware/key_auth.go`).
//!
//! The key comes from `X-API-Key`, else from the first `Authorization: Bearer <key>` value (the scheme is case
//! insensitive; blanks after the scheme's one space belong to the key). A bare `Authorization` value without a scheme is
//! never accepted. The header `X-API-Key` wins: a key that is refused is not tried again as a bearer token. A request
//! with no key at all gets the public flags when there are some. The headers are read as bytes: a value with bytes from
//! 0x80 up is a key like any other (a wrong one unless a flag set has it), never "no key".

use std::sync::Arc;

use axum::http::{Extensions, HeaderMap, HeaderValue, header};

use semaffore_core::state::{FlagSetState, Registry, Snapshot};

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

    /// The whole 401 body, as the JSON encoder of the Go relay writes it (semaphore `refusedKey` and its siblings):
    /// a constant, so that a refused request serialises nothing.
    ///
    /// ```
    /// use semaffore_http::auth::Refusal;
    ///
    /// assert_eq!(Refusal::Key.body(), "{\"message\":\"Unauthorized\"}\n");
    /// ```
    #[must_use]
    pub const fn body(self) -> &'static str {
        match self {
            Self::Missing => "{\"message\":\"missing value in request header\"}\n",
            Self::Invalid => "{\"message\":\"invalid value in request header\"}\n",
            Self::Key => "{\"message\":\"Unauthorized\"}\n",
            Self::Bearer => {
                "{\"message\":\"authenticating the API key: code=401, message=invalid key\"}\n"
            }
        }
    }
}

/// The rule every candidate key obeys, applied to the raw header bytes as Go applies it to the raw string: not empty
/// once spaces and tabs are trimmed, no control character. Bytes from 0x80 up are fine (letters of any script, and
/// Latin-1 bytes that are no UTF-8 at all): such a value is a key, and a wrong one when no flag set has it.
fn is_key(candidate: &[u8]) -> bool {
    candidate.iter().any(|b| !matches!(b, b' ' | b'\t'))
        && candidate.iter().all(|&b| b >= 0x20 && b != 0x7F)
}

fn bearer_token(value: &[u8]) -> Option<&[u8]> {
    let prefix = value.get(..BEARER.len())?;
    if !prefix.eq_ignore_ascii_case(BEARER.as_bytes()) {
        return None;
    }
    let token = value.get(BEARER.len()..)?;
    is_key(token).then_some(token)
}

/// The flag set of a candidate key. Flag set keys are text, so bytes that are no UTF-8 match none; the lookup is the
/// same hashed bucket and constant-time compare for every key.
fn resolve(snapshot: &Snapshot, key: &[u8]) -> Option<Arc<FlagSetState>> {
    snapshot.resolve(std::str::from_utf8(key).ok()?)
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
        .map_or(&[][..], HeaderValue::as_bytes);
    if is_key(x_api_key) {
        return resolve(snapshot, x_api_key).map(Some).ok_or(Refusal::Key);
    }
    if let Some(token) = headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .find_map(|v| bearer_token(v.as_bytes()))
    {
        return resolve(snapshot, token).map(Some).ok_or(Refusal::Bearer);
    }
    if !headers.contains_key(header::AUTHORIZATION) {
        return snapshot.public().map(Some).ok_or(Refusal::Missing);
    }
    Err(Refusal::Invalid)
}

/// An accepted request: the flag set of its key and the snapshot it was found in.
///
/// The check ahead of the router puts it in the extensions of that one request and the handler takes it out, so that
/// the key is looked up once. The type is private to this crate: only [`authenticate`] makes one.
#[derive(Clone)]
pub(crate) struct Admitted {
    pub(crate) snapshot: Arc<Snapshot>,
    pub(crate) set: Option<Arc<FlagSetState>>,
}

impl Admitted {
    pub(crate) fn check(snapshot: Arc<Snapshot>, headers: &HeaderMap) -> Result<Self, Refusal> {
        let set = authenticate(&snapshot, headers)?;
        Ok(Self { snapshot, set })
    }

    /// What the check ahead of the router found; a request that did not pass there is checked here.
    pub(crate) fn of(
        extensions: &mut Extensions,
        headers: &HeaderMap,
        registry: &Registry,
    ) -> Result<Self, Refusal> {
        extensions
            .remove::<Self>()
            .map_or_else(|| Self::check(registry.load(), headers), Ok)
    }
}

/// Whether the request carries a credential in a header.
#[must_use]
pub fn carries_credential(headers: &HeaderMap) -> bool {
    headers.contains_key(X_API_KEY) || headers.contains_key(header::AUTHORIZATION)
}
