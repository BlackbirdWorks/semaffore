//! Secret references of the bootstrap file, read at the start by the adapters.

use base64::Engine;
use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use semaffore_config::Secret;

/// The padding `=` of a value removed, as semaphore `stripPadding`: none is accepted; with padding the value is whole
/// groups of 4 with exactly the padding its last group needs, and `=` appears nowhere else.
fn strip_padding(text: &str) -> Option<&str> {
    let body = text.trim_end_matches('=');
    let pad = text.len().saturating_sub(body.len());
    if pad == 0 {
        return Some(body);
    }
    let last = body.len().checked_rem(4)?;
    if body.is_empty() || pad > 2 || text.len().checked_rem(4)? != 0 || last.checked_add(pad)? != 4
    {
        return None;
    }
    Some(body)
}

/// A base64 value as semaphore `decodeBase64` reads it.
///
/// The standard or URL-safe alphabet, padded or not, blanks and line breaks ignored anywhere, and trailing CR and LF of
/// the decoded text removed. `None` for anything else.
///
/// # Examples
///
/// ```
/// use semaffore_core::secret::decode_base64;
///
/// assert_eq!(decode_base64("aGVsbG8=").as_deref(), Some("hello"));
/// assert_eq!(decode_base64("!!!"), None);
/// ```
#[must_use]
pub fn decode_base64(text: &str) -> Option<String> {
    let clean: String = text
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\r' | '\n'))
        .collect();
    let body = strip_padding(&clean)?;
    let bytes = STANDARD_NO_PAD
        .decode(body)
        .or_else(|_| URL_SAFE_NO_PAD.decode(body))
        .ok()?;
    let text = String::from_utf8(bytes).ok()?;
    Some(text.trim_end_matches(['\r', '\n']).to_owned())
}

/// A secret reference that is present in the file and cannot be resolved. Carries no variable content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the secret cannot be resolved")]
pub struct Unresolved;

async fn secret_text(
    secret: &Secret,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, Unresolved> {
    if let Some(name) = secret.from_env.as_deref().filter(|n| !n.is_empty()) {
        return var(name).map(Some).ok_or(Unresolved);
    }
    if let Some(name) = secret.from_env_b64.as_deref().filter(|n| !n.is_empty()) {
        let text = var(name).ok_or(Unresolved)?;
        return decode_base64(&text).map(Some).ok_or(Unresolved);
    }
    let Some(path) = secret.from_file.as_deref().filter(|p| !p.is_empty()) else {
        return Ok(None);
    };
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(|_| Unresolved)?;
    Ok(Some(text.trim_end_matches(['\r', '\n']).to_owned()))
}

/// [`resolve_secret_with`] the variables of the process.
///
/// # Errors
/// [`Unresolved`], as [`resolve_secret_with`].
pub async fn resolve_secret(secret: Option<&Secret>) -> Result<Option<String>, Unresolved> {
    resolve_secret_with(secret, |name| std::env::var(name).ok()).await
}

/// The text of a secret reference, as semaphore `Secret.Resolve` reads it, with `var` giving the value of an
/// environment variable (`None` when it is not set).
///
/// `fromEnv` as it is, `fromEnvB64` decoded, `fromFile` without its trailing line break. `Ok(None)` when the key is
/// absent or names no source. The text is never logged.
///
/// # Errors
/// [`Unresolved`] when the reference is there and cannot be read: a variable that is not set, a value that is not
/// base64, a file that is missing or unreadable (as `specCredentials` of semaphore, which fails the start).
///
/// # Examples
///
/// ```
/// use semaffore_core::secret::resolve_secret_with;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// assert_eq!(resolve_secret_with(None, |_| None).await, Ok(None));
/// # }
/// ```
pub async fn resolve_secret_with(
    secret: Option<&Secret>,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, Unresolved> {
    match secret {
        Some(s) => secret_text(s, var).await,
        None => Ok(None),
    }
}
