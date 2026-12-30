//! The metadata of a flag as its answers carry it.

use std::collections::BTreeMap;

use serde_json::Value;

/// The metadata of a flag as JSON values, in the order of the names.
///
/// One list and not a map: the smallest map takes room for eleven entries, in every flag that is served.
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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnswerMetadata(Box<[(String, Value)]>);

impl AnswerMetadata {
    /// The entry `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self
            .0
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()?;
        self.0.get(at).map(|(_, value)| value)
    }

    /// The entries, in the order of the names.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }
}

/// Of two entries of one name the later one stays, as in a map.
impl FromIterator<(String, Value)> for AnswerMetadata {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(entries: I) -> Self {
        let sorted: BTreeMap<_, _> = entries.into_iter().collect();
        Self(sorted.into_iter().collect())
    }
}
