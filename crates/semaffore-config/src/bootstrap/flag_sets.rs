//! The `flags` and `flagSets` blocks.

use serde::Deserialize;

use crate::apikey::ApiKey;
use crate::ignored::Unread;
use crate::scalar::Duration;

/// A flag or segments entry of the default flag set.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagEntry {
    /// Connection name.
    pub connection: String,
    /// One object.
    pub key: Option<String>,
    /// Every object below a prefix.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub prefix: Option<String>,
}

/// The `flags` block: the flag set named `default`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct DefaultFlagSet {
    /// Flag files.
    pub sources: Vec<FlagEntry>,
    /// Segments files.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub segments: Vec<FlagEntry>,
    /// Plain string API keys; none means public.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub api_keys: Vec<ApiKey>,
}

/// A place that holds flag set files.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSetSource {
    /// Connection name.
    pub connection: String,
    /// Key prefix.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub prefix: Option<String>,
    /// One object.
    pub key: Option<String>,
}

/// The `flagSets` block.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FlagSets {
    /// Time between two looks at the sources.
    pub poll_interval: Option<Duration>,
    /// Poll spread, 0 up to (not including) 1; default 0.1.
    pub jitter: Option<f64>,
    /// Object budget of one source per look.
    pub max_objects: Option<i64>,
    /// Ignored: the sources are only polled.
    #[serde(default)]
    pub event_accelerator: Unread,
    /// Sources.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub sources: Vec<FlagSetSource>,
}
