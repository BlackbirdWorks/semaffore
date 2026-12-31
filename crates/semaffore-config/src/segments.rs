//! The segments file (port of `flagspec.SegmentsDocument`).

use std::collections::BTreeSet;

use serde::de::IntoDeserializer as _;
use serde::{Deserialize, Serialize};

use crate::bootstrap::BreakerSettings;
use crate::error::{ConfigError, ReadFault};
use crate::scalar::Duration;
use crate::{Header, MEMBER, UnknownKeys};

const API_VERSION: &str = "semaphore/v1";
const MAX_MEMBERS: usize = 100_000;
const MAX_MEMBER_LEN: usize = 4096;
const MAX_MEMBER_BYTES: usize = 4 << 20;
const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 512;

/// Mode of a dynamic segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// Pull the whole set (default).
    Snapshot,
    /// Ask the store for each evaluation.
    Lookup,
}

/// Layout in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Layout {
    /// One set.
    Set,
    /// One key per member (lookup only).
    Keys,
}

/// What a segment that does not exist in the store means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MissingKey {
    /// No member (default).
    NotMember,
    /// Unknown.
    Unknown,
}

/// What a lookup that could not be answered becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SegmentOnError {
    /// Not a member (default).
    NotMember,
    /// Unknown.
    Unknown,
    /// A member.
    Member,
}

/// How the version of a dynamic segment is learned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentVersion {
    /// A version the document carries.
    #[serde(default, deserialize_with = "unless_empty_text")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// A version key in the store.
    #[serde(default, deserialize_with = "unless_empty_text")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Poll period of the key.
    #[serde(default, deserialize_with = "unless_empty_text")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval: Option<String>,
}

/// The cache of one lookup segment. Unlike the rest of the file this block is strict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentLru {
    /// Cached answers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<i64>,
    /// Locks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shards: Option<i64>,
    /// Member time to live.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl: Option<Duration>,
    /// Non-member time to live.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub negative_ttl: Option<Duration>,
    /// Cache on or off (default on).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Hold the whole set in memory (default on).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold: Option<bool>,
}

/// One segment, static (`members`) or dynamic (`connection`).
///
/// It is written as JSON as semaphore writes it (with [`crate::gojson`]): the hash of that text is the identity of the
/// definition, the same on both relays.
///
/// # Examples
///
/// ```
/// use semaffore_config::{SegmentsDocument, gojson};
///
/// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{name: beta, members: [u]}]\n";
/// let (document, _) = SegmentsDocument::from_yaml_noting(text)?;
/// assert_eq!(gojson::to_vec(&document.segments[0])?, br#"{"name":"beta","members":["u"]}"#);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentDefinition {
    /// Name used by `segment("name")`.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub name: String,
    /// Connection of the bootstrap file.
    #[serde(default, deserialize_with = "unless_empty_text")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// Members of a static segment.
    #[serde(default, deserialize_with = "members")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<String>>,
    /// Mode.
    #[serde(default, deserialize_with = "unless_empty_word")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<Mode>,
    /// Key of the set or prefix of the member keys.
    #[serde(default, deserialize_with = "unless_empty_text")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Layout.
    #[serde(default, deserialize_with = "unless_empty_word")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
    /// Missing key meaning.
    #[serde(default, deserialize_with = "unless_empty_word")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_key: Option<MissingKey>,
    /// Lookup failure meaning.
    #[serde(default, deserialize_with = "unless_empty_word")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_error: Option<SegmentOnError>,
    /// Version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<SegmentVersion>,
    /// Cache.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lru: Option<SegmentLru>,
    /// The circuit breaker of a lookup segment: each key written overrides `segments.resolver.default.breaker`. It is
    /// left out of the JSON: it is no part of the identity of the definition.
    #[serde(default, skip_serializing)]
    pub breaker: Option<BreakerSettings>,
}

impl SegmentDefinition {
    /// The members written in the definition: all that decides who is in a static segment, beside its name. An id is
    /// matched as it is, with no `normalize` and no length bound; whatever else comes to decide it belongs in the digest
    /// of the segment, which the bulk tag holds. Every field is named here, so a new one is looked at.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{name: beta, members: [u]}]\n";
    /// let (document, _) = SegmentsDocument::from_yaml_noting(text)?;
    /// assert_eq!(document.segments[0].static_members().count(), 1);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn static_members(&self) -> impl Iterator<Item = &String> {
        let Self {
            name: _,
            connection: _,
            members,
            mode: _,
            key: _,
            layout: _,
            missing_key: _,
            on_error: _,
            version: _,
            lru: _,
            breaker: _,
        } = self;
        members.iter().flatten()
    }
}

/// A segments file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SegmentsDocument {
    /// `semaphore/v1` (empty means current).
    pub api_version: Option<String>,
    /// `Segments`.
    pub kind: Option<String>,
    /// Definitions.
    #[serde(default, deserialize_with = "definitions")]
    pub segments: Vec<SegmentDefinition>,
}

impl SegmentsDocument {
    /// Read and validate a YAML segments file: `apiVersion` and `kind` must be there (`flagspec.UnmarshalSegments`).
    /// The result also tells the keys the document does not know ([`UnknownKeys`], as `segments[0].onEror`, never a
    /// value). Such a key is not an error.
    ///
    /// # Errors
    /// A decode error, or [`ConfigError::Invalid`] with the path of the broken field.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u], extra: 1}\n";
    /// let (document, unknown) = SegmentsDocument::from_yaml_noting(text)?;
    /// assert_eq!(document.segments[0].name, "beta");
    /// assert_eq!(unknown.count(), 1);
    /// assert_eq!(unknown.paths(), ["segments[0].<name on line 4 column 32>"]);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        let (doc, unknown, header) = Self::read(text)?;
        require_header(&header)?;
        doc.validate()?;
        Ok((doc, unknown))
    }

    /// One reading of the text for the typed fields, the merge keys and the unknown keys, as the flag files are read:
    /// what no field asks for is never decoded, so it cannot refuse the file. A text without a document is one without
    /// a header.
    fn read(text: &str) -> Result<(Self, UnknownKeys, Header), ConfigError> {
        let (doc, unknown, header) = Self::read_document(text).map_err(|error| match error {
            // the reasons of the tree are worded for flag variations; semaphore tells a decode error
            ConfigError::Invalid { .. } => ConfigError::Read(ReadFault::Decode { line: None }),
            other @ (ConfigError::Yaml(_)
            | ConfigError::Read(_)
            | ConfigError::NotSupported { .. }
            | ConfigError::SetFileKeys { .. }
            | ConfigError::Many(_)) => other,
        })?;
        let empty = Self {
            api_version: None,
            kind: None,
            segments: Vec::new(),
        };
        Ok((doc.unwrap_or(empty), unknown, header))
    }

    fn validate(&self) -> Result<(), ConfigError> {
        // a name defined twice is not refused: the first definition stands and the relay warns of the later one
        self.segments
            .iter()
            .enumerate()
            // one is told, so no more are built: a definition can break a rule with every member
            .find_map(|(index, seg)| broken_rules(index, seg, 1).list.into_iter().next())
            .map_or(Ok(()), Err)
    }
}

/// How many broken rules of one definition are told.
const MAX_BROKEN: usize = 20;

impl SegmentDefinition {
    /// The first broken rules of one definition, in the order of `flagspec.checkSegments`, and how many more there
    /// are.
    pub(crate) fn faults(&self, index: usize) -> (Vec<ConfigError>, usize) {
        let mut all = broken_rules(index, self, usize::MAX).list;
        let more = all.len().saturating_sub(MAX_BROKEN);
        all.truncate(MAX_BROKEN);
        (all, more)
    }
}

fn broken_rules(index: usize, seg: &SegmentDefinition, cap: usize) -> Broken {
    let path = format!("segments[{index}]");
    let mut broken = Broken {
        list: Vec::new(),
        cap,
        more: false,
    };
    if !valid_name(&seg.name) {
        broken.add(
            format!("{path}.name"),
            "not 1 to 64 characters of a-z, 0-9, _ and -",
        );
    }
    match (&seg.connection, &seg.members) {
        (Some(_), Some(members)) => {
            broken.add(
                path.clone(),
                "has both a connection (dynamic) and members (static): give one",
            );
            // the values are judged whichever of the two is taken out
            validate_members(&mut broken, &path, members);
            validate_dynamic(&mut broken, &path, seg);
        }
        (None, None) => broken.add(
            path,
            "needs a connection (dynamic segment) or members (static segment)",
        ),
        (None, Some(members)) => validate_static(&mut broken, &path, seg, members),
        (Some(_), None) => validate_dynamic(&mut broken, &path, seg),
    }
    broken
}

/// The broken rules of one definition, `cap` at most.
struct Broken {
    list: Vec<ConfigError>,
    cap: usize,
    more: bool,
}

impl Broken {
    fn add(&mut self, path: impl Into<String>, reason: &'static str) {
        if self.list.len() < self.cap {
            self.list.push(ConfigError::invalid(path, reason));
        } else {
            self.more = true;
        }
    }
}

impl SegmentsDocument {
    /// A file names its kind and version (`flagspec.UnmarshalSegments`). The text as written counts, so a `!!binary`
    /// header is refused.
    pub(crate) fn header_faults(
        [api_version, kind]: &Header,
    ) -> impl Iterator<Item = ConfigError> + use<> {
        let kind = (kind.as_deref() != Some("Segments"))
            .then(|| ConfigError::invalid("kind", "kind must be Segments"));
        let version = (api_version.as_deref() != Some(API_VERSION))
            .then(|| ConfigError::invalid("apiVersion", "unsupported apiVersion"));
        kind.into_iter().chain(version)
    }
}

fn require_header(header: &Header) -> Result<(), ConfigError> {
    SegmentsDocument::header_faults(header)
        .next()
        .map_or(Ok(()), Err)
}

/// Empty strings are absent keys (semaphore keeps the fields as strings and tests them against `""`).
fn unless_empty_text<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.filter(|text| !text.is_empty()))
}

fn unless_empty_word<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    unless_empty_text(deserializer)?
        .map(|text| T::deserialize(text.into_deserializer()))
        .transpose()
}

/// A null item of the list is no definition, as `yaml.v3` leaves it out.
fn definitions<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<SegmentDefinition>, D::Error> {
    Ok(
        Option::<Vec<Option<SegmentDefinition>>>::deserialize(deserializer)?
            .map_or_default(|items| items.into_iter().flatten().collect()),
    )
}

/// A member is a string and nothing else (`flagspec.MemberList`): a null, a number or a date is refused, not turned
/// into text.
struct Member(String);

impl<'de> Deserialize<'de> for Member {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Strict;
        impl<'de> serde::de::Visitor<'de> for Strict {
            type Value = Member;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a string")
            }

            fn visit_newtype_struct<D: serde::Deserializer<'de>>(
                self,
                inner: D,
            ) -> Result<Member, D::Error> {
                String::deserialize(inner).map(Member)
            }
        }
        deserializer.deserialize_newtype_struct(MEMBER, Strict)
    }
}

fn members<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Ok(Option::<Vec<Member>>::deserialize(deserializer)?
        .map(|items| items.into_iter().map(|member| member.0).collect()))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn validate_static(broken: &mut Broken, path: &str, seg: &SegmentDefinition, members: &[String]) {
    for (field, set) in [
        ("mode", seg.mode.is_some()),
        ("key", seg.key.is_some()),
        ("layout", seg.layout.is_some()),
        ("missingKey", seg.missing_key.is_some()),
        ("version", seg.version.is_some()),
        ("lru", seg.lru.is_some()),
        ("breaker", seg.breaker.is_some()),
    ] {
        if set {
            broken.add(
                format!("{path}.{field}"),
                "is for a dynamic segment: a static segment has members",
            );
        }
    }
    validate_members(broken, path, members);
}

/// The rules of the members themselves, whatever else the definition holds.
fn validate_members(broken: &mut Broken, path: &str, members: &[String]) {
    if members.len() > MAX_MEMBERS {
        // not walked, as semaphore: each member would be kept to find duplicates
        broken.add(format!("{path}.members"), "too many members");
        return;
    }
    let mut seen = BTreeSet::new();
    for (index, member) in members.iter().enumerate() {
        if broken.more {
            break;
        }
        if member.is_empty() || member.len() > MAX_MEMBER_LEN {
            broken.add(
                format!("{path}.members[{index}]"),
                "is empty or longer than 4096 bytes",
            );
        }
        if !seen.insert(member.as_str()) {
            broken.add(
                format!("{path}.members[{index}]"),
                "is a duplicate of an earlier member",
            );
        }
    }
    if members
        .iter()
        .fold(0_usize, |total, member| total.saturating_add(member.len()))
        > MAX_MEMBER_BYTES
    {
        broken.add(format!("{path}.members"), "more than 4 MiB of members");
    }
}

fn validate_dynamic(broken: &mut Broken, path: &str, seg: &SegmentDefinition) {
    if !seg
        .connection
        .as_deref()
        .is_some_and(crate::bootstrap::valid_name)
    {
        broken.add(
            format!("{path}.connection"),
            "does not match ^[a-z][a-z0-9-]{0,62}$",
        );
    }
    let mode = seg.mode.unwrap_or(Mode::Snapshot);
    if seg.layout == Some(Layout::Keys) && mode == Mode::Snapshot {
        broken.add(format!("{path}.layout"), "the keys layout is lookup-only");
    }
    if seg.key.as_deref().is_some_and(|k| k.len() > MAX_KEY_LEN) {
        broken.add(format!("{path}.key"), "is longer than 512 bytes");
    }
    if let Some(version) = &seg.version {
        validate_version(broken, &format!("{path}.version"), version);
    }
    if let Some(breaker) = seg.breaker {
        validate_breaker(broken, &format!("{path}.breaker"), mode, breaker);
    }
    if let Some(lru) = &seg.lru {
        let here = format!("{path}.lru");
        if mode != Mode::Lookup {
            broken.add(
                here.clone(),
                "applies to lookup mode only: a snapshot segment holds its set in memory",
            );
        }
        for (key, number) in [("maxEntries", lru.max_entries), ("shards", lru.shards)] {
            if number.is_some_and(|n| n < 1) {
                broken.add(format!("{here}.{key}"), "must be at least 1");
            }
        }
    }
}

fn validate_breaker(broken: &mut Broken, path: &str, mode: Mode, breaker: BreakerSettings) {
    if mode != Mode::Lookup {
        broken.add(
            path,
            "applies to lookup mode only: a snapshot segment holds its set in memory",
        );
    }
    if breaker.failures.is_some_and(|n| n < 1) {
        broken.add(format!("{path}.failures"), "must be at least 1");
    }
}

fn validate_version(broken: &mut Broken, path: &str, version: &SegmentVersion) {
    if version.value.is_some() && version.key.is_some() {
        broken.add(path, "value and key are mutually exclusive");
    }
    if [&version.value, &version.key]
        .into_iter()
        .flatten()
        .any(|text| text.len() > MAX_KEY_LEN)
    {
        broken.add(path, "value or key is longer than 512 bytes");
    }
    let Some(interval) = &version.interval else {
        return;
    };
    let here = format!("{path}.interval");
    if version.key.is_none() {
        broken.add(here, "needs a key");
        return;
    }
    match interval.parse::<Duration>() {
        Err(_) => broken.add(here, "is not a duration such as 5s"),
        Ok(parsed) => {
            let span = parsed.get();
            if span < std::time::Duration::from_millis(100)
                || span > std::time::Duration::from_hours(24)
            {
                broken.add(here, "must be between 100ms and 24h");
            }
        }
    }
}
