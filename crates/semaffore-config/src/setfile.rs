//! Flag set files: the S3 form (`flagsource.SetFile`, strict) and the document form (`flagspec.FlagSetFile`).

use std::collections::BTreeMap;

use serde::de::{Error, IgnoredAny};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_saphyr::Spanned;

use crate::apikey::ApiKey;
use crate::error::ConfigError;
use crate::rules::null_default;
use crate::{Place, Told, valid_name, yaml};

/// One line of the flags or segments list of a flag set file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Entry {
    /// Connection of the bootstrap file; empty means the one of the flag set file. One that no bootstrap file may
    /// declare is held as it is told ([`Told::at`](crate::Told::at)): a secret can be written where a name belongs.
    #[serde(default)]
    pub connection: Option<String>,
    /// One object.
    #[serde(default, deserialize_with = "set_text")]
    pub key: Option<String>,
    /// Every object below a directory.
    #[serde(default, deserialize_with = "set_text")]
    pub prefix: Option<String>,
}

/// A `prefix` names a folder: a slash ends it (semaphore `normalize` and `resolvePrefix`), so that `team` holds nothing
/// of `team-secret/`. An empty one stays empty: the whole connection.
///
/// ```
/// let mut prefix = String::from("team");
/// semaffore_config::as_folder(&mut prefix);
/// assert_eq!(prefix, "team/");
/// ```
pub fn as_folder(prefix: &mut String) {
    if !prefix.is_empty() && !prefix.ends_with('/') {
        prefix.push('/');
    }
}

/// A `name` or `connection` that no bootstrap or flag set file may declare is not told: a secret can be written where
/// a name belongs.
fn unname(name: &mut Option<String>) {
    if name.as_deref().is_some_and(fails_name_rule) {
        *name = Some(Told::at(Place::Unknown).to_string());
    }
}
/// Whether a written name fails the name rule.
fn fails_name_rule(name: &str) -> bool {
    !name.is_empty() && !valid_name(name)
}

// semaphore tells a key or prefix that is not set by the empty string
fn set_text<'de, D: Deserializer<'de>>(from: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(from).map(|text| text.filter(|text| !text.is_empty()))
}

/// A flag set file as the relay reads it from a source: strict, one document.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SetFile {
    /// Name; defaults to the file name without its extension. One that no flag set may have is held as it is told
    /// ([`Told::at`](crate::Told::at)): a secret can be written where a name belongs.
    #[serde(default)]
    pub name: Option<String>,
    /// Plain API keys. Every entry is a written string; required unless [`SetFile::public`] is true.
    #[serde(default, deserialize_with = "strict_keys")]
    pub api_keys: Vec<ApiKey>,
    /// Serve the flag set to callers without an API key. Only a YAML boolean; cannot be combined with keys.
    #[serde(default, deserialize_with = "strict_flag")]
    pub public: bool,
    /// Flag files.
    #[serde(default, deserialize_with = "null_default")]
    pub flags: Vec<Entry>,
    /// Segments files.
    #[serde(default, deserialize_with = "null_default")]
    pub segments: Vec<Entry>,
}

// the problems of `apiKeys` and `public`, in semaphore's words (`flagsource/setfile.go`)
const WRONG_TYPE: &str = "wrong type";
const NOT_A_STRING: &str = "apiKeys entries must be strings";
const NULL_KEY: &str = "apiKeys must not contain a null entry";
const EMPTY_KEY: &str = "apiKeys must not contain an empty key";
const PUBLIC_AND_KEYS: &str = "public: true cannot be combined with apiKeys";
const NO_KEYS: &str = "flag set has no API keys (add apiKeys or set public: true)";
// marks a reason of the two fields, so that it is told from any other reason of the reader
const KEYS_MARK: &str = "set-file-keys:";

fn refused<E: Error>(reason: &str) -> E {
    E::custom(format_args!("{KEYS_MARK}{reason}"))
}

// read as a value first: an error of the text itself stays the reader's own, and is never a fault of the keys
fn strict_keys<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<ApiKey>, D::Error> {
    match Value::deserialize(from)? {
        Value::Null => Ok(Vec::new()),
        Value::Array(entries) => entries.into_iter().map(strict_key).collect(),
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            Err(refused(WRONG_TYPE))
        }
    }
}

/// One entry of `apiKeys`: a string as written, not empty. A number or a null is not coerced.
fn strict_key<E: Error>(entry: Value) -> Result<ApiKey, E> {
    match entry {
        Value::String(text) if text.is_empty() => Err(refused(EMPTY_KEY)),
        Value::String(text) => Ok(ApiKey::from(text)),
        Value::Null => Err(refused(NULL_KEY)),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            Err(refused(NOT_A_STRING))
        }
    }
}

fn strict_flag<'de, D: Deserializer<'de>>(from: D) -> Result<bool, D::Error> {
    match Value::deserialize(from)? {
        Value::Null => Ok(false),
        Value::Bool(flag) => Ok(flag),
        Value::Number(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(refused(WRONG_TYPE))
        }
    }
}

/// The reading error of `apiKeys` or `public` as its own variant; any other error as it is.
fn key_fault(error: ConfigError) -> ConfigError {
    let ConfigError::Yaml(yaml) = &error else {
        return error;
    };
    let reason = [WRONG_TYPE, NOT_A_STRING, NULL_KEY, EMPTY_KEY]
        .into_iter()
        .find(|reason| yaml.message().contains(&format!("{KEYS_MARK}{reason}")));
    let line = yaml.location().map(crate::error::Location::line);
    reason.map_or(error, |reason| ConfigError::SetFileKeys { line, reason })
}

/// `apiKeys` and `public` alone, whatever else the file says.
#[derive(Deserialize)]
struct KeySettings {
    #[serde(default, rename = "apiKeys", deserialize_with = "strict_keys")]
    _api_keys: Vec<ApiKey>,
    #[serde(default, rename = "public", deserialize_with = "strict_flag")]
    _public: bool,
}

/// The fault of `apiKeys` or `public` in a file that another fault stopped the reader of first, else `error`: such a
/// file is never served, not from its last good content either.
fn settings_fault(text: &str, error: ConfigError) -> ConfigError {
    let fault = if matches!(error, ConfigError::SetFileKeys { .. }) {
        error
    } else {
        match yaml::from_str::<Option<KeySettings>>(text).map_err(key_fault) {
            Err(fault @ ConfigError::SetFileKeys { .. }) => fault,
            Ok(_) | Err(_) => return error,
        }
    };
    // a text that does not read at all says nothing of its keys, wherever the reader met them
    yaml::from_str::<Value>(text).err().unwrap_or(fault)
}

/// The fields of a [`SetFile`] that may be shown.
#[derive(Serialize)]
struct Keyless<'a> {
    name: Option<&'a str>,
    flags: &'a [Entry],
    segments: &'a [Entry],
}

impl SetFile {
    /// Every reason why the `apiKeys` and `public` of the file are refused, each with the key path it is about; the
    /// first is the one the loader tells. Empty when both are accepted.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("apiKeys: [' ', ' ']\npublic: true\n")?;
    /// assert_eq!(set.key_settings_faults().len(), 3);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn key_settings_faults(&self) -> Vec<(String, &'static str)> {
        let blank = self.api_keys.iter().enumerate();
        let mut faults: Vec<(String, &'static str)> = blank
            .filter(|(_, key)| key.expose().trim().is_empty())
            .map(|(at, _)| (format!("apiKeys[{at}]"), EMPTY_KEY))
            .collect();
        if self.public && !self.api_keys.is_empty() {
            faults.push(("public".to_owned(), PUBLIC_AND_KEYS));
        } else if !self.public && self.api_keys.is_empty() {
            faults.push(("apiKeys".to_owned(), NO_KEYS));
        }
        faults
    }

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
            // no part of what is served, and `/info` digests stay as they were
            public: _,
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

    /// The flag set file that `text` writes. A `name` or `connection` that breaks the name rule is read as
    /// `<name not shown>`.
    ///
    /// # Errors
    /// [`ConfigError::Yaml`] (unknown key, wrong type, more than one document), [`ConfigError::SetFileKeys`] for
    /// `apiKeys` with a null, empty or non-string entry or a `public` that is no boolean, or [`ConfigError::Invalid`]
    /// for a text without a document. A document that is a null (`~`) is a set file with nothing in it. Whether the keys and `public` fit together is for the reader of the flag set.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("flags:\n  - {connection: a b, key: a.yaml}\n")?;
    /// assert_eq!(set.flags[0].connection.as_deref(), Some("<name not shown>"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        let read = yaml::from_str::<Option<Self>>(text)
            .map_err(|error| settings_fault(text, key_fault(error)))?;
        let mut file = match read {
            Some(file) => file,
            None => without_document(text)?,
        };
        unname(&mut file.name);
        let entries = file.flags.iter_mut().chain(&mut file.segments);
        entries.for_each(|entry| unname(&mut entry.connection));
        Ok(file)
    }

    /// Do not tell the `connection` of an entry that names no connection of the bootstrap file, which `declared` knows:
    /// a secret can be written there, also in the shape of a valid name.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let mut set = SetFile::from_yaml("flags:\n  - {connection: q1, key: a.yaml}\n")?;
    /// SetFile::tell_undeclared(set.flags.iter_mut(), |name| name == "files");
    /// assert_eq!(set.flags[0].connection.as_deref(), Some("<name not shown>"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn tell_undeclared<'a>(
        entries: impl Iterator<Item = &'a mut Entry>,
        declared: impl Fn(&str) -> bool,
    ) {
        for entry in entries {
            // the empty name is that of the set file's own connection
            let told = entry.connection.as_deref().is_some_and(|connection| {
                !connection.is_empty() && valid_name(connection) && !declared(connection)
            });
            if told {
                entry.connection = Some(Told::at(Place::Unknown).to_string());
            }
        }
    }

    /// The line of the entry (`flags[1].connection`) or the setting (`public`) each path is about, in a file that has
    /// the shape of a set file.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let lines = SetFile::lines_of("name: a\nflags:\n  - {}\n", ["flags[0]", "public"].into_iter());
    /// assert_eq!(lines, [Some(3), None]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(text: &str, paths: impl Iterator<Item = &'a str>) -> Vec<Option<usize>> {
        let lines = yaml::from_str::<Option<Lines>>(text)
            .ok()
            .flatten()
            .unwrap_or_default();
        paths.map(|path| lines.of(path)).collect()
    }
}

/// A text that reads as no value: a document that is a null sets nothing, so the keys it had are gone, as in
/// semaphore; a text with no document at all is an empty file. The reader takes only the second as a map.
fn without_document(text: &str) -> Result<SetFile, ConfigError> {
    match yaml::from_str::<BTreeMap<String, String>>(text) {
        Ok(_) => Err(ConfigError::invalid("flag set file", "the file is empty")),
        Err(_) => Ok(SetFile::default()),
    }
}

/// Where the parts of a set file start.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lines {
    name: Option<Spanned<IgnoredAny>>,
    api_keys: Option<Spanned<IgnoredAny>>,
    public: Option<Spanned<IgnoredAny>>,
    flags: Option<Vec<Spanned<IgnoredAny>>>,
    segments: Option<Vec<Spanned<IgnoredAny>>>,
}

impl Lines {
    fn of(&self, path: &str) -> Option<usize> {
        let root = path.split(['.', '[']).next().unwrap_or_default();
        let setting = match root {
            "name" => &self.name,
            "apiKeys" => &self.api_keys,
            "public" => &self.public,
            "flags" => return entry_line(self.flags.as_deref(), path),
            "segments" => return entry_line(self.segments.as_deref(), path),
            _ => return None,
        };
        setting.as_ref().and_then(yaml::line_of)
    }
}

/// The line of the entry that `list[at]` names, of the first entry for the list alone.
fn entry_line(list: Option<&[Spanned<IgnoredAny>]>, path: &str) -> Option<usize> {
    let at = path
        .split_once('[')
        .and_then(|(_, rest)| rest.split_once(']'))
        .and_then(|(at, _)| at.parse::<usize>().ok());
    list?.get(at.unwrap_or_default()).and_then(yaml::line_of)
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
        let doc: Self = yaml::from_str::<Option<Self>>(text)?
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
