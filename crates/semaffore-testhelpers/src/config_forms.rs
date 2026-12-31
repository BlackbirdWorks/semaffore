//! Short forms over `semaffore-config` that only tests call.

use std::collections::BTreeMap;

use semaffore_config::{ConfigError, Metadata, SetFile, SoundEntry};
use yaml_serde::Value;

/// The flag set file that `text` writes, as [`SetFile::from_yaml_told`] reads it with no name told.
///
/// ```
/// use semaffore_testhelpers::set_file_from_yaml;
///
/// let set = set_file_from_yaml("name: checkout\nflags:\n  - key: flags/checkout.yaml\n")?;
/// assert_eq!(set.flags[0].key.as_deref(), Some("flags/checkout.yaml"));
/// assert!(set.segments.is_empty());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
///
/// # Errors
/// Those of [`SetFile::from_yaml_told`].
pub fn set_file_from_yaml(text: &str) -> Result<SetFile, ConfigError> {
    SetFile::from_yaml_told(text, &BTreeMap::new())
}

/// The entries of `flags` and `segments` in `text` that can be read, with no name told.
///
/// ```
/// use semaffore_testhelpers::sound_entries;
///
/// let [flags, segments] = sound_entries("public: 1\nflags:\n  - {key: a.yaml}\n  - {key: [1]}\n");
/// assert_eq!((flags.len(), segments.len()), (2, 0));
/// ```
#[must_use]
pub fn sound_entries(text: &str) -> [Vec<SoundEntry>; 2] {
    SetFile::sound_entries_told(text, &BTreeMap::new())
}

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
