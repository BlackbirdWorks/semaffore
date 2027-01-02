//! The API key: a secret that never prints and is compared in constant time.

use std::fmt;
use std::hash::{Hash, Hasher};

use serde::Deserialize;
use serde::de::{Deserializer, Error, Visitor};
use zeroize::Zeroize as _;

/// A plain string API key. `Debug` and `Display` print a fixed placeholder, so a key cannot reach a log by accident.
///
/// # Examples
///
/// ```
/// use semaffore_config::ApiKey;
///
/// let key: ApiKey = semaffore_config::yaml::from_str("example")?;
/// assert_eq!(key.expose(), "example");
/// assert!(!format!("{key:?}").contains("example"));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Clone)]
pub struct ApiKey(String);

impl Drop for ApiKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// A key is a YAML string: a number or a boolean is refused, as semaphore refuses it (`expected a string`).
struct TextOnly;

impl Visitor<'_> for TextOnly {
    type Value = ApiKey;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<ApiKey, E> {
        Ok(ApiKey(value.to_owned()))
    }
}

impl<'de> Deserialize<'de> for ApiKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(TextOnly)
    }
}

impl ApiKey {
    /// The key text, for hashing and for comparison. Never log it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for ApiKey {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(<redacted>)")
    }
}

impl fmt::Display for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Compare two keys without stopping at the first difference (semaphore `keyindex.equal`). Only the length leaks.
#[must_use]
pub fn constant_time_eq(configured: &str, presented: &str) -> bool {
    // the comparison of a library: the compiler cannot make it stop at the first difference, and an accepted request
    // pays no optimisation barrier per byte of its key
    constant_time_eq::constant_time_eq(configured.as_bytes(), presented.as_bytes())
}

impl PartialEq for ApiKey {
    fn eq(&self, other: &Self) -> bool {
        constant_time_eq(&self.0, &other.0)
    }
}

impl Eq for ApiKey {}

impl Hash for ApiKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}
