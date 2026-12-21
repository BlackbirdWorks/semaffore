//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_norway::Value;

use crate::date::UtcTime;
use crate::error::ConfigError;
mod yamlscalar;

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
    #[serde(default, deserialize_with = "variation_names")]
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
    #[serde(default, deserialize_with = "variation_names")]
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
        let mut flags: Self = serde_norway::from_str(text)?;
        let overlays = yamlscalar::overlays(text)?;
        for (key, flag) in &mut flags.0 {
            let Some(overlay) = overlays.get(key) else {
                continue;
            };
            if let Some(variations) = &mut flag.variations {
                patch(variations, &overlay.variations);
            }
            for (step, read) in flag
                .scheduled_rollout
                .iter_mut()
                .flatten()
                .zip(&overlay.steps)
            {
                if let Some(variations) = &mut step.variations {
                    patch(variations, read);
                }
            }
        }
        Ok(flags)
    }
}

/// The names of a map, its values read and dropped.
struct Names(Vec<String>);

impl<'de> Deserialize<'de> for Names {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct NamesVisitor;
        impl<'de> serde::de::Visitor<'de> for NamesVisitor {
            type Value = Names;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Names, A::Error> {
                let mut names = Vec::new();
                while let Some(name) = map.next_key::<String>()? {
                    map.next_value::<serde::de::IgnoredAny>()?;
                    names.push(name);
                }
                Ok(Names(names))
            }
        }
        deserializer.deserialize_map(NamesVisitor)
    }
}

/// The first pass reads the names only: the values are read by `yamlscalar`, which sees how each scalar was written.
fn variation_names<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Value>>, D::Error> {
    let names: Option<Names> = Option::deserialize(deserializer)?;
    Ok(names.map(|names| {
        names
            .0
            .into_iter()
            .map(|name| (name, Value::Null))
            .collect()
    }))
}

/// Put the variations of the second pass in place of those of the first.
fn patch(variations: &mut BTreeMap<String, Value>, read: &BTreeMap<String, Value>) {
    for (name, value) in read {
        if let Some(slot) = variations.get_mut(name) {
            slot.clone_from(value);
        }
    }
}
