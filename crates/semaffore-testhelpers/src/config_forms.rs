//! Short forms over `semaffore-config` that only tests call.

use semaffore_config::Metadata;
use serde_json::Value;

/// The value of the entry `name` of `metadata`.
///
/// ```
/// use std::collections::BTreeMap;
///
/// use semaffore_config::Metadata;
///
/// let metadata = Metadata::from(BTreeMap::from([("team".to_owned(), "core".into())]));
/// assert!(semaffore_testhelpers::metadata_value(&metadata, "team").is_some());
/// assert!(semaffore_testhelpers::metadata_value(&metadata, "owner").is_none());
/// ```
#[must_use]
pub fn metadata_value<'a>(metadata: &'a Metadata, name: &str) -> Option<&'a Value> {
    metadata
        .iter()
        .find_map(|(held, value)| (held == name).then_some(value))
}
