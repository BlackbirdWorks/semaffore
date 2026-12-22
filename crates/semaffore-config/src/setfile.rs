//! Flag set files: the S3 form (`flagsource.SetFile`, strict) and the document form (`flagspec.FlagSetFile`).

use serde::Deserialize;

use crate::apikey::ApiKey;
use crate::error::ConfigError;

/// One line of the flags or segments list of a flag set file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Entry {
    /// Connection of the bootstrap file; empty means the one of the flag set file.
    pub connection: Option<String>,
    /// One object.
    pub key: Option<String>,
    /// Every object below a directory.
    pub prefix: Option<String>,
}

/// A flag set file as the relay reads it from a source: strict, one document.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SetFile {
    /// Name; defaults to the file name without its extension.
    pub name: Option<String>,
    /// Plain API keys; none means public.
    #[serde(default)]
    pub api_keys: Vec<ApiKey>,
    /// Flag files.
    #[serde(default)]
    pub flags: Vec<Entry>,
    /// Segments files.
    #[serde(default)]
    pub segments: Vec<Entry>,
}

impl SetFile {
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
        let file = serde_norway::from_str::<Option<Self>>(text)?;
        // `flagsource.DecodeSetFile`: no document at all is an empty file, a null document is a set file with nothing
        // in it (it then has no source to serve). Only the latter has a scalar that reads as a string
        if file.is_none() && serde_norway::from_str::<String>(text).is_err() {
            return Err(ConfigError::invalid("flag set file", "the file is empty"));
        }
        Ok(file.unwrap_or_default())
    }
}

/// One flag set of a `kind: FlagSet` document.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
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
        let doc: Self = serde_norway::from_str(text)?;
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
