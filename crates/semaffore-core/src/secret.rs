//! Secret references of the bootstrap file, read at the start by the adapters.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::Secret;

async fn secret_text(secret: &Secret) -> Option<String> {
    let text = if let Some(name) = secret.from_env.as_deref().filter(|n| !n.is_empty()) {
        std::env::var(name).ok()?
    } else if let Some(name) = secret.from_env_b64.as_deref().filter(|n| !n.is_empty()) {
        let raw = std::env::var(name).ok()?;
        String::from_utf8(STANDARD.decode(raw.trim()).ok()?).ok()?
    } else {
        let path = secret.from_file.as_deref().filter(|p| !p.is_empty())?;
        tokio::fs::read_to_string(path).await.ok()?
    };
    Some(text.trim().to_owned())
}

/// The text of an optional secret reference (`fromEnv`, `fromEnvB64`, `fromFile`), trimmed; `None` when it is not set
/// or cannot be read. The text is never logged.
pub async fn optional_secret(secret: Option<&Secret>) -> Option<String> {
    match secret {
        Some(s) => secret_text(s).await,
        None => None,
    }
}
