//! The segments file (port of `flagspec.SegmentsDocument`).

use std::collections::BTreeSet;

use serde::Deserialize;

use crate::error::ConfigError;
use crate::scalar::Duration;

const API_VERSION: &str = "semaphore/v1";
const MAX_MEMBERS: usize = 100_000;
const MAX_MEMBER_LEN: usize = 4096;
const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 512;

/// Mode of a dynamic segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// Pull the whole set (default).
    Snapshot,
    /// Ask the store for each evaluation.
    Lookup,
}

/// Layout in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Layout {
    /// One set.
    Set,
    /// One key per member (lookup only).
    Keys,
}

/// What a segment that does not exist in the store means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MissingKey {
    /// No member (default).
    NotMember,
    /// Unknown.
    Unknown,
}

/// What a lookup that could not be answered becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnError {
    /// Not a member (default).
    NotMember,
    /// Unknown.
    Unknown,
    /// A member.
    Member,
}

/// How the version of a dynamic segment is learned.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentVersion {
    /// A version the document carries.
    pub value: Option<String>,
    /// A version key in the store.
    pub key: Option<String>,
    /// Poll period of the key.
    pub interval: Option<String>,
}

/// The cache of one lookup segment. Unlike the rest of the file this block is strict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SegmentLru {
    /// Cached answers.
    pub max_entries: Option<i64>,
    /// Locks.
    pub shards: Option<i64>,
    /// Member time to live.
    pub ttl: Option<Duration>,
    /// Non-member time to live.
    pub negative_ttl: Option<Duration>,
    /// Cache on or off (default on).
    pub enabled: Option<bool>,
    /// Hold the whole set in memory (default on).
    pub hold: Option<bool>,
}

/// One segment, static (`members`) or dynamic (`connection`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentDefinition {
    /// Name used by `segment("name")`.
    pub name: String,
    /// Connection of the bootstrap file.
    pub connection: Option<String>,
    /// Members of a static segment.
    pub members: Option<Vec<String>>,
    /// Mode.
    pub mode: Option<Mode>,
    /// Key of the set or prefix of the member keys.
    pub key: Option<String>,
    /// Layout.
    pub layout: Option<Layout>,
    /// Missing key meaning.
    pub missing_key: Option<MissingKey>,
    /// Lookup failure meaning.
    pub on_error: Option<OnError>,
    /// Version.
    pub version: Option<SegmentVersion>,
    /// Cache.
    pub lru: Option<SegmentLru>,
}

/// A segments file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentsDocument {
    /// `semaphore/v1` (empty means current).
    pub api_version: Option<String>,
    /// `Segments`.
    pub kind: Option<String>,
    /// Definitions.
    pub segments: Vec<SegmentDefinition>,
}

impl SegmentsDocument {
    /// Read and validate a YAML segments file.
    ///
    /// # Errors
    /// A YAML error, or [`ConfigError::Invalid`] with the path of the broken field.
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        let doc: Self = serde_norway::from_str(text)?;
        doc.validate()?;
        Ok(doc)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self
            .api_version
            .as_deref()
            .is_some_and(|v| v != API_VERSION)
        {
            return Err(ConfigError::invalid("apiVersion", "unsupported apiVersion"));
        }
        if self.kind.as_deref().is_some_and(|k| k != "Segments") {
            return Err(ConfigError::invalid("kind", "kind must be Segments"));
        }
        let mut seen = BTreeSet::new();
        for (index, seg) in self.segments.iter().enumerate() {
            let path = format!("segments[{index}]");
            if !valid_name(&seg.name) {
                return Err(ConfigError::invalid(
                    format!("{path}.name"),
                    "not 1 to 64 characters of a-z, 0-9, _ and -",
                ));
            }
            if !seen.insert(seg.name.as_str()) {
                return Err(ConfigError::invalid(
                    format!("{path}.name"),
                    "duplicate name",
                ));
            }
            match (&seg.connection, &seg.members) {
                (Some(_), Some(_)) => {
                    return Err(ConfigError::invalid(
                        path,
                        "has both a connection (dynamic) and members (static): give one",
                    ));
                }
                (None, None) => {
                    return Err(ConfigError::invalid(
                        path,
                        "needs a connection (dynamic segment) or members (static segment)",
                    ));
                }
                (None, Some(members)) => validate_static(&path, seg, members)?,
                (Some(_), None) => validate_dynamic(&path, seg)?,
            }
        }
        Ok(())
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn validate_static(
    path: &str,
    seg: &SegmentDefinition,
    members: &[String],
) -> Result<(), ConfigError> {
    for (field, set) in [
        ("mode", seg.mode.is_some()),
        ("key", seg.key.is_some()),
        ("layout", seg.layout.is_some()),
        ("missingKey", seg.missing_key.is_some()),
        ("version", seg.version.is_some()),
        ("lru", seg.lru.is_some()),
    ] {
        if set {
            return Err(ConfigError::invalid(
                format!("{path}.{field}"),
                "is for a dynamic segment: a static segment has members",
            ));
        }
    }
    if members.len() > MAX_MEMBERS {
        return Err(ConfigError::invalid(
            format!("{path}.members"),
            "too many members",
        ));
    }
    let mut seen = BTreeSet::new();
    for (index, member) in members.iter().enumerate() {
        let here = format!("{path}.members[{index}]");
        if member.is_empty() || member.len() > MAX_MEMBER_LEN {
            return Err(ConfigError::invalid(
                here,
                "is empty or longer than 4096 bytes",
            ));
        }
        if !seen.insert(member.as_str()) {
            return Err(ConfigError::invalid(
                here,
                "is a duplicate of an earlier member",
            ));
        }
    }
    Ok(())
}

fn validate_dynamic(path: &str, seg: &SegmentDefinition) -> Result<(), ConfigError> {
    let mode = seg.mode.unwrap_or(Mode::Snapshot);
    if seg.layout == Some(Layout::Keys) && mode == Mode::Snapshot {
        return Err(ConfigError::invalid(
            format!("{path}.layout"),
            "the keys layout is lookup-only",
        ));
    }
    if seg.key.as_deref().is_some_and(|k| k.len() > MAX_KEY_LEN) {
        return Err(ConfigError::invalid(
            format!("{path}.key"),
            "is longer than 512 bytes",
        ));
    }
    if let Some(version) = &seg.version {
        let here = format!("{path}.version");
        if version.value.is_some() && version.key.is_some() {
            return Err(ConfigError::invalid(
                here,
                "value and key are mutually exclusive",
            ));
        }
        if version.interval.is_some() && version.key.is_none() {
            return Err(ConfigError::invalid(
                format!("{here}.interval"),
                "needs a key",
            ));
        }
        if let Some(interval) = &version.interval {
            let parsed: Duration = interval.parse().map_err(|_| {
                ConfigError::invalid(format!("{here}.interval"), "is not a duration such as 5s")
            })?;
            let span = parsed.get();
            if span < std::time::Duration::from_millis(100)
                || span > std::time::Duration::from_hours(24)
            {
                return Err(ConfigError::invalid(
                    format!("{here}.interval"),
                    "must be between 100ms and 24h",
                ));
            }
        }
    }
    if seg.lru.is_some() && mode != Mode::Lookup {
        return Err(ConfigError::invalid(
            format!("{path}.lru"),
            "applies to lookup mode only: a snapshot segment holds its set in memory",
        ));
    }
    if let Some(lru) = &seg.lru
        && (lru.max_entries.is_some_and(|n| n < 1) || lru.shards.is_some_and(|n| n < 1))
    {
        return Err(ConfigError::invalid(
            format!("{path}.lru"),
            "must be at least 1",
        ));
    }
    Ok(())
}
