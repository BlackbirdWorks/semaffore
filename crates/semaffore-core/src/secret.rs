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

async fn secret_text(secret: &Secret) -> Option<String> {
    if let Some(name) = secret.from_env.as_deref().filter(|n| !n.is_empty()) {
        return std::env::var(name).ok();
    }
    if let Some(name) = secret.from_env_b64.as_deref().filter(|n| !n.is_empty()) {
        return decode_base64(&std::env::var(name).ok()?);
    }
    let path = secret.from_file.as_deref().filter(|p| !p.is_empty())?;
    let text = tokio::fs::read_to_string(path).await.ok()?;
    Some(text.trim_end_matches(['\r', '\n']).to_owned())
}

/// The text of an optional secret reference, as semaphore `Secret.Resolve` reads it.
///
/// `fromEnv` as it is, `fromEnvB64` decoded, `fromFile` without its trailing line break; `None` when it is not set or
/// cannot be read. The text is never logged.
pub async fn optional_secret(secret: Option<&Secret>) -> Option<String> {
    match secret {
        Some(s) => secret_text(s).await,
        None => None,
    }
}
