//! The metadata of a flag as its answers carry it.

use std::collections::BTreeMap;

use semaffore_config::Metadata;
use serde_json::Value;

const CACHEABLE: &str = "semaphore_cacheable";
const LEGACY_CACHEABLE: &str = "gofeatureflag_cacheable";

/// The metadata of a flag as JSON values, in the order of the names.
///
/// Shares the [`Metadata`] stored on the flag (zero extra allocations at load) and precomputes whether every entry is
/// a scalar and whether any cacheable key is present, so response serialization skips per-entry checks.
///
/// # Examples
///
/// ```
/// use semaffore_eval::AnswerMetadata;
/// use serde_json::json;
///
/// let metadata: AnswerMetadata = [("tier".to_owned(), json!(1)), ("owner".to_owned(), json!("core"))]
///     .into_iter()
///     .collect();
///
/// assert_eq!(metadata.get("owner"), Some(&json!("core")));
/// assert_eq!(metadata.get("team"), None);
/// assert_eq!(metadata.iter().map(|(name, _)| name).collect::<Vec<_>>(), ["owner", "tier"]);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnswerMetadata {
    entries: Metadata,
    all_scalar: bool,
    has_cacheable: bool,
}

impl Default for AnswerMetadata {
    fn default() -> Self {
        Self {
            entries: Metadata::default(),
            all_scalar: true,
            has_cacheable: false,
        }
    }
}

impl AnswerMetadata {
    /// Wrap the flag's metadata without copying its entries.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::AnswerMetadata;
    ///
    /// let empty = AnswerMetadata::from_config(None);
    /// assert!(empty.is_empty());
    /// assert!(empty.all_scalar());
    /// assert!(!empty.has_cacheable());
    /// ```
    #[must_use]
    pub fn from_config(metadata: Option<&Metadata>) -> Self {
        let Some(entries) = metadata.filter(|m| !m.is_empty()) else {
            return Self::default();
        };
        let all_scalar = entries
            .values()
            .all(|v| matches!(v, Value::Bool(_) | Value::String(_) | Value::Number(_)));
        let has_cacheable = entries
            .iter()
            .any(|(name, _)| name == CACHEABLE || name == LEGACY_CACHEABLE);
        Self {
            entries: entries.clone(),
            all_scalar,
            has_cacheable,
        }
    }

    /// Whether no entry is held.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::AnswerMetadata;
    ///
    /// assert!(AnswerMetadata::default().is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether every held entry is a boolean, string, or number.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::AnswerMetadata;
    /// use serde_json::json;
    ///
    /// let scalar: AnswerMetadata = [("a".to_owned(), json!(1))].into_iter().collect();
    /// let nested: AnswerMetadata = [("a".to_owned(), json!([1]))].into_iter().collect();
    /// assert!(scalar.all_scalar());
    /// assert!(!nested.all_scalar());
    /// ```
    #[must_use]
    pub const fn all_scalar(&self) -> bool {
        self.all_scalar
    }

    /// Whether either cacheable key is held (`semaphore_cacheable` or `gofeatureflag_cacheable`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_eval::AnswerMetadata;
    /// use serde_json::json;
    ///
    /// let with_key: AnswerMetadata = [("semaphore_cacheable".to_owned(), json!(true))]
    ///     .into_iter()
    ///     .collect();
    /// assert!(with_key.has_cacheable());
    /// assert!(!AnswerMetadata::default().has_cacheable());
    /// ```
    #[must_use]
    pub const fn has_cacheable(&self) -> bool {
        self.has_cacheable
    }

    /// The entry `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.entries.get(name)
    }

    /// The entries, in the order of the names.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Value)> {
        self.entries
            .iter()
            .map(|(name, value)| (name.as_str(), value))
    }
}

/// Of two entries of one name the later one stays, as in a map.
impl FromIterator<(String, Value)> for AnswerMetadata {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(entries: I) -> Self {
        let sorted: BTreeMap<_, _> = entries.into_iter().collect();
        let metadata = Metadata::from(sorted);
        Self::from_config(Some(&metadata))
    }
}
