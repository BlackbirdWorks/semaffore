//! The connection types of semaphore with no adapter here ([`Connection::Unsupported`](super::Connection)). A new
//! adapter takes its name out of the `serde` aliases of the enum, out of [`NOT_YET_TYPES`] and out of
//! [`semaphore_serves`].

use crate::Told;
use crate::connection_place;
use std::collections::BTreeMap;

use yaml_serde::Value;

use crate::error::ConfigError;
use crate::ignored::IgnoredKey;
use crate::rules::{STARTUP_FAIL, STARTUP_NOT_SUPPORTED};
use crate::segments::{Mode, SegmentDefinition};

/// The connection types of semaphore with no adapter here: the names of [`Connection::Unsupported`].
const NOT_YET_TYPES: &[&str] = &[
    "kinesis",
    "sqs",
    "redshift",
    "http",
    "github",
    "gitlab",
    "bitbucket",
    "googleStorage",
    "azureBlobStorage",
    "kubernetesConfigMap",
    "redis",
    "mongodb",
    "postgresql",
    "dynamodb",
];

/// The connections of a type with no adapter here, name to type: segment definitions and flag set files can name them
/// after the start, and are refused then.
#[must_use]
pub(super) fn unusable_connections(root: &Value) -> BTreeMap<String, String> {
    IgnoredKey::get(root, "connections")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter_map(|(name, connection)| {
            let kind = IgnoredKey::get(connection, "type").and_then(Value::as_str)?;
            NOT_YET_TYPES
                .contains(&kind)
                .then(|| Some((name.as_str()?.to_owned(), kind.to_owned())))
                .flatten()
        })
        .collect()
}

/// What semaphore refuses of the `startup` key of a connection with no adapter here, used or not (`decode.go`
/// `refuseKey`): `fail` on every type, and anything but `skip` on a type with no start-up check (every one but redis).
#[must_use]
pub(super) fn startup_faults(root: &Value) -> Vec<ConfigError> {
    let kinds = unusable_connections(root);
    let Some(connections) = IgnoredKey::get(root, "connections") else {
        return Vec::new();
    };
    kinds
        .iter()
        .filter_map(|(name, kind)| {
            // a written `null` is a key too
            let connection = IgnoredKey::get(connections, name)?;
            let value = connection.as_mapping()?.get("startup")?;
            let reason = match value.as_str() {
                Some("fail") => STARTUP_FAIL,
                Some("skip") => return None,
                _ if kind == "redis" => return None,
                _ => STARTUP_NOT_SUPPORTED,
            };
            let name = Told::chosen(name, connection_place(root, name));
            Some(ConfigError::invalid(
                format!("connections.{name}.startup"),
                reason,
            ))
        })
        .collect()
}

/// Whether semaphore would serve `definition` from a connection of type `kind`, one of those with no adapter here: a
/// flag set that asks for it is refused and not served as if the segment were empty.
///
/// # Examples
///
/// ```
/// use semaffore_config::{SegmentsDocument, semaphore_serves};
///
/// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u]}\n";
/// let document = SegmentsDocument::from_yaml_noting(text)?.0;
/// let definition = &document.segments[0];
/// assert!(semaphore_serves("redis", definition));
/// assert!(!semaphore_serves("http", definition));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[must_use]
pub fn semaphore_serves(kind: &str, definition: &SegmentDefinition) -> bool {
    match kind {
        "redis" => true,
        "dynamodb" => definition.key.is_none(),
        "mongodb" => definition.mode.unwrap_or(Mode::Snapshot) == Mode::Snapshot,
        _ => false,
    }
}
