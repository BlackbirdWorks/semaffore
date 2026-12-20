//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_norway::Value;

use crate::error::ConfigError;
use crate::scalar::UtcTime;

/// What a rule does when its query fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnError {
    /// Skip the rule.
    Skip,
    /// Count it as a match.
    Match,
}

/// One end of a progressive rollout.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressiveRolloutStep {
    /// Variation reached.
    pub variation: Option<String>,
    /// Percentage reached.
    pub percentage: Option<f64>,
    /// Date reached.
    pub date: Option<UtcTime>,
}

/// A rule ramped from an initial to an end step.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressiveRollout {
    /// Start.
    pub initial: Option<ProgressiveRolloutStep>,
    /// End.
    pub end: Option<ProgressiveRolloutStep>,
}

/// A targeting rule or the default rule.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    /// Name.
    pub name: Option<String>,
    /// Query in the rule language, kept as text until the parser exists.
    pub query: Option<String>,
    /// Fixed variation.
    pub variation: Option<String>,
    /// Percentages by variation.
    pub percentage: Option<BTreeMap<String, f64>>,
    /// Progressive rollout.
    pub progressive_rollout: Option<ProgressiveRollout>,
    /// Disabled rule.
    pub disable: Option<bool>,
    /// Query failure behaviour.
    pub on_error: Option<OnError>,
}

/// A time window for an experiment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Experimentation {
    /// Start.
    pub start: Option<UtcTime>,
    /// End.
    pub end: Option<UtcTime>,
}

/// Fields of a flag changed at a date.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledStep {
    /// When it applies.
    pub date: Option<UtcTime>,
    /// Track events.
    pub track_events: Option<bool>,
    /// Disable.
    pub disable: Option<bool>,
    /// Version.
    pub version: Option<String>,
    /// Variations (flag values, free by nature).
    pub variations: Option<BTreeMap<String, Value>>,
    /// Targeting.
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    pub bucketing_key: Option<String>,
    /// Default rule.
    pub default_rule: Option<Rule>,
    /// Experimentation.
    pub experimentation: Option<Experimentation>,
    /// Metadata (user data by nature).
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// Span attributes a flag adds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FlagSpanAttributes {
    /// Request headers.
    #[serde(default)]
    pub request_headers: Vec<String>,
    /// Metadata keys.
    #[serde(default)]
    pub flag_metadata: Vec<String>,
}

/// One flag.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Flag {
    /// Track events.
    pub track_events: Option<bool>,
    /// Disabled flag.
    pub disable: Option<bool>,
    /// Version.
    pub version: Option<String>,
    /// Converter.
    pub converter: Option<String>,
    /// Variation values by name (flag values, free by nature).
    pub variations: Option<BTreeMap<String, Value>>,
    /// Targeting rules.
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    pub bucketing_key: Option<String>,
    /// Default rule.
    pub default_rule: Option<Rule>,
    /// Scheduled steps.
    pub scheduled_rollout: Option<Vec<ScheduledStep>>,
    /// Experimentation window.
    pub experimentation: Option<Experimentation>,
    /// Metadata (user data by nature).
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Span attributes.
    pub span_attributes: Option<FlagSpanAttributes>,
}

/// A flag file: flag key to flag, no header. Keys keep their source text (`on`, `123`, `2024-01-01`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct Flags(pub BTreeMap<String, Flag>);

impl Flags {
    /// Read a YAML flag file.
    ///
    /// # Errors
    /// A YAML error when the text does not fit the model.
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        Ok(serde_norway::from_str(text)?)
    }
}
