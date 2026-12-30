//! Flag set files: the S3 form (`flagsource.SetFile`, strict) and the document form (`flagspec.FlagSetFile`).

use std::collections::BTreeMap;

use serde::de::{Error, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::MEMBER;
use crate::apikey::ApiKey;
use crate::error::ConfigError;
use crate::rules::written_places;
use crate::{Names, Told, UNWRITTEN, valid_name};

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

/// A `name` or `connection` that no bootstrap or flag set file may declare is told by where it stands, never by what
/// it is: a secret can be written where a name belongs. A name that `told` holds, a refused connection of the
/// bootstrap file, is told as that file has it, so that the two still match.
fn unname(name: &mut Option<String>, path: &str, names: &Names, told: &BTreeMap<String, String>) {
    if let Some(name) = name
        && fails_name_rule(name)
    {
        *name = told.get(name).map_or_else(
            || Told::at(names.value_place(path, name)).to_string(),
            Clone::clone,
        );
    }
}
/// Whether a written name fails the name rule.
fn fails_name_rule(name: &str) -> bool {
    !name.is_empty() && name != UNWRITTEN && !valid_name(name)
}

// semaphore tells a key or prefix that is not set by the empty string
fn set_text<'de, D: Deserializer<'de>>(from: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(from).map(|text| text.filter(|text| !text.is_empty()))
}

/// What of an [`Entry`] is written and does not read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnreadEntry {
    /// The `connection`.
    pub connection: bool,
    /// The `key` or the `prefix`: each stands in the entry as a name that no rule refuses.
    pub files: bool,
}

/// An entry of a flag set file as far as it reads, with its place in its list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoundEntry {
    /// The place in the list.
    pub at: usize,
    /// The values that read.
    pub entry: Entry,
    /// The values that do not.
    pub unread: UnreadEntry,
}

type KeyFaults = Vec<(String, &'static str)>;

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
    #[serde(default)]
    pub flags: Vec<Entry>,
    /// Segments files.
    #[serde(default)]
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

/// One entry of `apiKeys`: a string as written, not empty. A number, a date or a null is not coerced.
struct StrictKey(String);

impl<'de> Deserialize<'de> for StrictKey {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Written;
        impl<'de> Visitor<'de> for Written {
            type Value = StrictKey;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a string")
            }
            fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
                Err(refused(NULL_KEY))
            }
            fn visit_some<D: Deserializer<'de>>(self, from: D) -> Result<Self::Value, D::Error> {
                let text = from
                    .deserialize_newtype_struct(MEMBER, Self)
                    .map_err(|_| refused::<D::Error>(NOT_A_STRING))?;
                if text.0.is_empty() {
                    return Err(refused(EMPTY_KEY));
                }
                Ok(text)
            }
            fn visit_newtype_struct<D: Deserializer<'de>>(
                self,
                from: D,
            ) -> Result<Self::Value, D::Error> {
                String::deserialize(from).map(StrictKey)
            }
        }
        from.deserialize_option(Written)
    }
}

fn refused<E: Error>(reason: &str) -> E {
    E::custom(format_args!("{KEYS_MARK}{reason}"))
}

fn strict_keys<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<ApiKey>, D::Error> {
    let keys = Option::<Vec<StrictKey>>::deserialize(from).map_err(|error| {
        // an entry says its own reason; anything else is a value that is no list
        if error.to_string().contains(KEYS_MARK) {
            error
        } else {
            refused(WRONG_TYPE)
        }
    })?;
    Ok(keys
        .into_iter()
        .flatten()
        .map(|key| ApiKey::from(key.0))
        .collect())
}

fn strict_flag<'de, D: Deserializer<'de>>(from: D) -> Result<bool, D::Error> {
    Option::<bool>::deserialize(from)
        .map(Option::unwrap_or_default)
        .map_err(|_| refused(WRONG_TYPE))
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

/// The fault of `apiKeys` or `public` in a file that another fault stopped the reader of first, else `error`. `yaml.v3`
/// (`flagsource.DecodeSetFile`) goes on past an unknown field or a value of the wrong type, and these two fields end
/// the reading: their fault is the answer wherever it stands. A text that is no YAML, or that names a key twice, has
/// no such fields in either reader.
fn settings_fault(text: &str, error: ConfigError) -> ConfigError {
    if matches!(error, ConfigError::SetFileKeys { .. }) {
        return error;
    }
    match ConfigError::read_set_file::<Option<KeySettings>>(text).map_err(key_fault) {
        Err(fault @ ConfigError::SetFileKeys { .. }) => fault,
        Ok(_) | Err(_) => error,
    }
}

/// The fields of a [`SetFile`] that may be shown.
#[derive(Serialize)]
struct Keyless<'a> {
    name: Option<&'a str>,
    flags: &'a [Entry],
    segments: &'a [Entry],
}

impl SetFile {
    /// Why `apiKeys` and `public` do not say who may read the flag set, or `None` when they do (semaphore
    /// `validateSetKeys`): a blank key, both of them, or neither.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// assert!(SetFile::from_yaml("public: true\n")?.key_settings_fault().is_none());
    /// assert!(SetFile::from_yaml("name: x\n")?.key_settings_fault().is_some());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn key_settings_fault(&self) -> Option<&'static str> {
        let first = self.key_settings_faults().into_iter().next();
        first.map(|(_, reason)| reason)
    }

    /// Every such reason with the key path it is about; the first is that of [`SetFile::key_settings_fault`].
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

    /// The key settings of a text whose `apiKeys` or `public` does not decode (`refused`, in that order): every fault
    /// of what does read, with its key path, and each key that reads with its place in the list.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let (faults, keys) = SetFile::unread_key_settings("apiKeys: [' ', 5]\npublic: true\n", [true, false]);
    /// assert_eq!((faults.len(), keys.len()), (2, 1));
    /// ```
    #[must_use]
    pub fn unread_key_settings(
        text: &str,
        [keys_refused, public_refused]: [bool; 2],
    ) -> (KeyFaults, Vec<(usize, ApiKey)>) {
        let [items] = ConfigError::set_file_items::<StrictKey, 1>(text, ["apiKeys"]);
        let keys: Vec<(usize, ApiKey)> = items
            .into_iter()
            .map(|(at, key, _)| (at, ApiKey::from(key.0)))
            .collect();
        let [written] = ConfigError::set_file_items::<yaml_serde::Value, 1>(text, ["apiKeys"]);
        let public = Self::partial(text).is_some_and(|set| set.public);
        let mut faults: Vec<(String, &'static str)> = keys
            .iter()
            .filter(|(_, key)| key.expose().trim().is_empty())
            .map(|(at, _)| (format!("apiKeys[{at}]"), EMPTY_KEY))
            .collect();
        if public && !written.is_empty() {
            faults.push(("public".to_owned(), PUBLIC_AND_KEYS));
        } else if !public && written.is_empty() && !keys_refused && !public_refused {
            faults.push(("apiKeys".to_owned(), NO_KEYS));
        }
        (faults, keys)
    }

    /// What can be read of a text that does not decode, without the values that are refused.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let set = SetFile::partial("name: a\ncolour: 1\n");
    /// assert_eq!(set.and_then(|set| set.name).as_deref(), Some("a"));
    /// ```
    #[must_use]
    pub fn partial(text: &str) -> Option<Self> {
        let (mut file, places) = ConfigError::partial::<Self>(text)?;
        let names = ConfigError::read_names(text);
        file.unname(&names, &places, &BTreeMap::new());
        Some(file)
    }

    /// Every refused `name` and `connection` as it is told.
    fn unname(
        &mut self,
        names: &Names,
        places: &BTreeMap<String, Vec<usize>>,
        told: &BTreeMap<String, String>,
    ) {
        // a flag set name is no connection
        unname(&mut self.name, "name", names, &BTreeMap::new());
        for (list, entries) in [("flags", &mut self.flags), ("segments", &mut self.segments)] {
            for (at, entry) in entries.iter_mut().enumerate() {
                let path = written_places(&format!("{list}[{at}].connection"), places);
                unname(&mut entry.connection, &path, names, told);
            }
        }
    }

    /// Tell by where it stands the `connection` of each entry that names no connection of the bootstrap file, which
    /// `declared` knows: a secret can be written there, also in the shape of a valid name. Each entry comes with its
    /// list (`flags`, `segments`) and its place in it, and `text` is the file they were read from. A name that the
    /// reader refused is told that way already.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let text = "flags:\n  - {connection: q1, key: a.yaml}\n";
    /// let mut set = SetFile::from_yaml(text)?;
    /// let entries = set.flags.iter_mut().enumerate().map(|(at, entry)| ("flags", at, entry));
    /// SetFile::tell_undeclared(text, entries, |name| name == "files");
    /// assert_eq!(set.flags[0].connection.as_deref(), Some("<name on line 2 column 18>"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn tell_undeclared<'a>(
        text: &str,
        entries: impl Iterator<Item = (&'static str, usize, &'a mut Entry)>,
        declared: impl Fn(&str) -> bool,
    ) {
        let mut names = None;
        for (list, at, entry) in entries {
            let Some(connection) = &mut entry.connection else {
                continue;
            };
            // the empty name is that of the set file's own connection
            if connection.is_empty() || !valid_name(connection) || declared(connection) {
                continue;
            }
            // the file is read for its places only when one is wanted
            let names = names.get_or_insert_with(|| ConfigError::read_names(text));
            let path = format!("{list}[{at}].connection");
            *connection = Told::at(names.value_place(&path, connection)).to_string();
        }
    }

    /// The line of the deepest part of each path (`flags[1].connection`) that the text writes.
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let lines = SetFile::lines_of("name: a\nflags:\n  - {}\n", ["flags[0]", "public"].into_iter());
    /// assert_eq!(lines, [Some(3), None]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(text: &str, paths: impl Iterator<Item = &'a str>) -> Vec<Option<usize>> {
        ConfigError::lines_of_paths(text, paths)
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

    /// Read a YAML flag set file.
    ///
    /// # Errors
    /// A YAML error (unknown key, wrong type, more than one document), [`ConfigError::SetFileKeys`] for `apiKeys`
    /// with a null, empty or non-string entry or a `public` that is no boolean, or [`ConfigError::Invalid`] for a
    /// text without a document. Whether the keys and `public` fit together is for the reader of the flag set.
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
        Self::from_yaml_told(text, &BTreeMap::new())
    }

    /// [`SetFile::from_yaml`], where a refused `connection` that `told` holds, written name to told form
    /// ([`Checked::told_names`](crate::Checked::told_names)), is told in that form.
    ///
    /// # Errors
    /// Those of [`SetFile::from_yaml`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use semaffore_config::SetFile;
    ///
    /// let told = BTreeMap::from([("a b".to_owned(), "<one>".to_owned())]);
    /// let set = SetFile::from_yaml_told("flags:\n  - {connection: a b, key: a.yaml}\n", &told)?;
    /// assert_eq!(set.flags[0].connection.as_deref(), Some("<one>"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_told(
        text: &str,
        told: &BTreeMap<String, String>,
    ) -> Result<Self, ConfigError> {
        // `flagsource.ParseSetFile`: no document at all is an empty file, a null document is a set file with nothing
        // in it (it then has no source to serve)
        let mut file = ConfigError::read_set_file::<Option<Self>>(text)
            .map_err(|error| settings_fault(text, key_fault(error)))?
            .map(Option::unwrap_or_default)
            .ok_or_else(|| ConfigError::invalid("flag set file", "the file is empty"))?;
        // the text is read a second time for its places only when one is wanted: this is the path of every S3 read
        let entries = file.flags.iter().chain(&file.segments);
        let mut written = entries
            .filter_map(|entry| entry.connection.as_deref())
            .chain(file.name.as_deref());
        if written.any(fails_name_rule) {
            let names = ConfigError::read_names(text);
            file.unname(&names, &BTreeMap::new(), told);
        }
        Ok(file)
    }

    /// The `flags` and `segments` entries that decode on their own, of a file that may not decode as a whole: what a
    /// check can still look at.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let [flags, segments] = SetFile::sound_entries("public: 1\nflags:\n  - {key: a.yaml}\n  - {key: [1]}\n");
    /// assert_eq!((flags.len(), segments.len()), (2, 0));
    /// ```
    #[must_use]
    pub fn sound_entries(text: &str) -> [Vec<SoundEntry>; 2] {
        Self::sound_entries_told(text, &BTreeMap::new())
    }

    /// [`SetFile::sound_entries`], the refused connections told as [`SetFile::from_yaml_told`] tells them.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use semaffore_config::SetFile;
    ///
    /// let told = BTreeMap::from([("a b".to_owned(), "<one>".to_owned())]);
    /// let [flags, _] = SetFile::sound_entries_told("flags:\n  - {connection: a b}\n", &told);
    /// assert_eq!(flags[0].entry.connection.as_deref(), Some("<one>"));
    /// ```
    #[must_use]
    pub fn sound_entries_told(text: &str, told: &BTreeMap<String, String>) -> [Vec<SoundEntry>; 2] {
        let lists = ["flags", "segments"];
        let read = ConfigError::set_file_items::<Entry, 2>(text, lists);
        Self::told_entries(text, told, (lists, read))
    }

    /// [`SetFile::sound_entries`] with at most `max_aliased` bytes of text read through aliases over the whole file, in
    /// place of 64 MiB: the entries past that bound are not read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let text = "flags:\n  - &e {key: a.yaml}\n  - *e\n";
    /// let [all, _] = SetFile::sound_entries_within(text, 64);
    /// let [written, _] = SetFile::sound_entries_within(text, 0);
    /// assert_eq!((all.len(), written.len()), (2, 1));
    /// ```
    #[must_use]
    pub fn sound_entries_within(text: &str, max_aliased: usize) -> [Vec<SoundEntry>; 2] {
        let lists = ["flags", "segments"];
        let read = ConfigError::set_file_items_within::<Entry, 2>(text, lists, max_aliased);
        Self::told_entries(text, &BTreeMap::new(), (lists, read))
    }

    fn told_entries(
        text: &str,
        told: &BTreeMap<String, String>,
        (lists, read): ([&str; 2], ReadEntries),
    ) -> [Vec<SoundEntry>; 2] {
        let names = ConfigError::read_names(text);
        let mut list_names = lists.into_iter();
        read.map(|list| {
            let list_name = list_names.next().unwrap_or_default();
            list.into_iter()
                .map(|(at, mut entry, lost)| {
                    let lost_one = |field: &str| lost.iter().any(|path| path == field);
                    let unread = UnreadEntry {
                        connection: lost_one("connection"),
                        files: lost_one("key") || lost_one("prefix"),
                    };
                    // what is written still counts as written, whatever it holds
                    if lost_one("key") {
                        entry.key = Some("x".to_owned());
                    }
                    if lost_one("prefix") {
                        entry.prefix = Some("x".to_owned());
                    }
                    let path = format!("{list_name}[{at}].connection");
                    unname(&mut entry.connection, &path, &names, told);
                    SoundEntry { at, entry, unread }
                })
                .collect()
        })
    }

    /// Every fault of a text that does not decode as a flag set file, never a value; empty for one that does.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SetFile;
    ///
    /// let faults = SetFile::read_faults("flags: 1\nsegments: 2\n");
    /// assert_eq!(faults.len(), 2);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        ConfigError::set_file_faults::<Option<Self>>(text)
            .into_iter()
            .map(|fault| fault.replace(KEYS_MARK, ""))
            .collect()
    }
}

/// The entries of the two lists of a set file: each with its place in the list and the fields that were not read.
type ReadEntries = [Vec<(usize, Entry, Vec<String>)>; 2];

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
