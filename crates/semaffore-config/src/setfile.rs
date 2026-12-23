//! Flag set files: the S3 form (`flagsource.SetFile`, strict) and the document form (`flagspec.FlagSetFile`).

use serde::{Deserialize, Deserializer, Serialize};

use crate::apikey::ApiKey;
use crate::error::ConfigError;

/// One line of the flags or segments list of a flag set file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Entry {
    /// Connection of the bootstrap file; empty means the one of the flag set file.
    pub connection: Option<String>,
    /// One object.
    #[serde(default, deserialize_with = "set_text")]
    pub key: Option<String>,
    /// Every object below a directory.
    #[serde(default, deserialize_with = "set_text")]
    pub prefix: Option<String>,
}

// semaphore tells a key or prefix that is not set by the empty string
fn set_text<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(from).map(|text| text.filter(|text| !text.is_empty()))
}

/// A flag set file as the relay reads it from a source: strict, one document.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SetFile {
    /// Name; defaults to the file name without its extension.
    pub name: Option<String>,
    /// Plain API keys; none means public. A null entry is an empty key.
    #[serde(default, deserialize_with = "written_keys")]
    pub api_keys: Vec<ApiKey>,
    /// Flag files.
    #[serde(default)]
    pub flags: Vec<Entry>,
    /// Segments files.
    #[serde(default)]
    pub segments: Vec<Entry>,
}

/// The keys as `yaml.v3` decodes them into a list of strings: a number, a boolean or a date is its written text. An
/// empty entry becomes an empty key, which the loader refuses. semaphore drops it, so a list of empty entries only is
/// public there: a key that lost its value must not publish the set (as with GO Feature Flag, nobody reads it).
fn written_keys<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<ApiKey>, D::Error> {
    Ok(Vec::<Option<String>>::deserialize(deserializer)?
        .into_iter()
        .map(|key| ApiKey::from(key.unwrap_or_default()))
        .collect())
}

/// The fields of a [`SetFile`] that may be shown.
#[derive(Serialize)]
struct Keyless<'a> {
    name: Option<&'a str>,
    flags: &'a [Entry],
    segments: &'a [Entry],
}

impl SetFile {
    /// The definition as JSON, without the API keys: what a served checksum or size may be computed over. A hash of
    /// the file itself would let a reader test guessed keys.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("name: checkout\napiKeys: [example]\n")?;
    /// assert!(!set.without_keys().contains("example"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn without_keys(&self) -> String {
        // every field is named, so that a new one is placed on one side or the other
        let Self {
            name,
            api_keys: _,
            flags,
            segments,
        } = self;
        let keyless = Keyless {
            name: name.as_deref(),
            flags,
            segments,
        };
        // strings and lists only: serialising them does not fail
        serde_json::to_string(&keyless).unwrap_or_default()
    }

    /// Read a YAML flag set file.
    ///
    /// # Errors
    /// A YAML error (unknown key, wrong type, more than one document), or [`ConfigError::Invalid`] for a text without
    /// a document.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("name: checkout\nflags:\n  - key: flags/checkout.yaml\n")?;
    /// assert_eq!(set.flags[0].key.as_deref(), Some("flags/checkout.yaml"));
    /// assert!(set.segments.is_empty());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        // `flagsource.ParseSetFile`: no document at all is an empty file, a null document is a set file with nothing
        // in it (it then has no source to serve)
        ConfigError::read_set_file::<Option<Self>>(text)?
            .map(Option::unwrap_or_default)
            .ok_or_else(|| ConfigError::invalid("flag set file", "the file is empty"))
    }
}

/// One flag set of a `kind: FlagSet` document.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSet {
    /// Unique name.
    pub name: String,
    /// Names of flag objects.
    #[serde(default)]
    pub sources: Vec<String>,
    /// Names of segments objects.
    #[serde(default)]
    pub segment_sources: Vec<String>,
    /// Plain API keys.
    #[serde(default)]
    pub api_keys: Vec<ApiKey>,
}

/// The `kind: FlagSet` document of `flagspec`; forward compatible.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSetDocument {
    /// `semaphore/v1`.
    pub api_version: Option<String>,
    /// `FlagSet`.
    pub kind: Option<String>,
    /// Flag sets.
    pub flag_sets: Vec<FlagSet>,
}

impl FlagSetDocument {
    /// Read a YAML flag set document.
    ///
    /// # Errors
    /// A YAML error, or [`ConfigError::Invalid`] for a wrong header or a duplicate name.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{ConfigError, FlagSetDocument};
    ///
    /// let refused = FlagSetDocument::from_yaml("apiVersion: semaphore/v1\nkind: Segments\nflagSets: []\n");
    /// assert!(matches!(refused, Err(ConfigError::Invalid { .. })));
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        let doc: Self = ConfigError::read_yaml(text)?
            .ok_or_else(|| ConfigError::invalid("flagSets", "the document is empty"))?;
        if doc
            .api_version
            .as_deref()
            .is_some_and(|v| v != "semaphore/v1")
        {
            return Err(ConfigError::invalid("apiVersion", "unsupported apiVersion"));
        }
        if doc.kind.as_deref().is_some_and(|k| k != "FlagSet") {
            return Err(ConfigError::invalid("kind", "kind must be FlagSet"));
        }
        let mut names = std::collections::BTreeSet::new();
        for set in &doc.flag_sets {
            if !names.insert(set.name.as_str()) {
                return Err(ConfigError::invalid("flagSets", "duplicate name"));
            }
        }
        Ok(doc)
    }
}
