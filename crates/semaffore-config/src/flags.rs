//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_norway::Value;

use crate::Header;
use crate::date::UtcTime;
use crate::error::ConfigError;
use crate::segments::SegmentsDocument;
mod events;
mod yamltree;

pub use yamltree::UnknownKeys;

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
#[non_exhaustive]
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
    pub progressive_rollout: Option<Box<ProgressiveRollout>>,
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
#[non_exhaustive]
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
    #[serde(default, deserialize_with = "variation_values")]
    pub variations: Option<BTreeMap<String, Value>>,
    /// Targeting.
    #[serde(default, deserialize_with = "rules")]
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    pub bucketing_key: Option<String>,
    /// Default rule.
    pub default_rule: Option<Rule>,
    /// A step cannot change the span attributes of a flag: one that has the block is refused.
    pub span_attributes: Option<FlagSpanAttributes>,
    /// Experimentation.
    pub experimentation: Option<Experimentation>,
    /// Metadata (user data by nature).
    #[serde(default, deserialize_with = "metadata_values")]
    pub metadata: Option<BTreeMap<String, Value>>,
}

/// Span attributes a flag adds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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
    #[serde(default, deserialize_with = "variation_values")]
    pub variations: Option<BTreeMap<String, Value>>,
    /// Targeting rules.
    #[serde(default, deserialize_with = "rules")]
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
    #[serde(default, deserialize_with = "metadata_values")]
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Span attributes.
    pub span_attributes: Option<FlagSpanAttributes>,
}

/// A flag file: flag key to flag, no header. Keys keep their source text (`on`, `123`, `2024-01-01`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
#[non_exhaustive]
pub struct Flags(pub BTreeMap<String, Flag>);

impl Flags {
    /// Read a YAML flag file.
    ///
    /// # Errors
    /// A YAML error when the text does not fit the model.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let flags = Flags::from_yaml("f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")?;
    /// assert!(flags.0.contains_key("f"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        Self::from_yaml_noting(text).map(|(flags, _)| flags)
    }

    /// As [`Flags::from_yaml`], with the keys that no flag field knows ([`UnknownKeys`]: their number and the first
    /// paths, as `flag.targeting[0].key`, never a value). Such a key is not an error: the file is served without it.
    ///
    /// # Errors
    /// A YAML error when the text does not fit the model.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  extra: 1\n";
    /// let (flags, unknown) = Flags::from_yaml_noting(text)?;
    /// assert!(flags.0.contains_key("f"));
    /// assert_eq!(unknown.count(), 1);
    /// assert_eq!(unknown.paths(), ["f.extra"]);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        let (flags, unknown) = read_noting::<Self>(text)?;
        // the reader inserts one by one, which leaves the map nodes half empty; a collect fills them
        let flags = flags.map_or_else(BTreeMap::new, |flags| flags.0.into_iter().collect());
        Ok((Self(flags), unknown))
    }
}

/// Read `T` from the first document of `text`, and the keys no field of `T` knows. `None` for a text without a
/// document.
fn read_noting<T: serde::de::DeserializeOwned>(
    text: &str,
) -> Result<(Option<T>, UnknownKeys), ConfigError> {
    // semaphore reads a JSON text with its JSON reader before its YAML reader, and the first refuses numbers out of range
    if yamltree::is_json(text) {
        yamltree::Tree::parse_json(text)?;
    }
    let tree = yamltree::Tree::parse(text)?;
    let doc = yamltree::read(&tree)?;
    Ok((doc, tree.unknown_keys()))
}

impl SegmentsDocument {
    /// The segments file read as a flag file is: one reading of the text for the typed fields, the merge keys and the
    /// unknown keys. It lives here because the reader is private to this module.
    pub(crate) fn read_document(
        text: &str,
    ) -> Result<(Option<Self>, UnknownKeys, Header), ConfigError> {
        let parsed = if yamltree::is_json(text) {
            yamltree::Tree::parse_json(text)
        } else {
            yamltree::Tree::parse(text)
        };
        // `yaml.v3` reads a byte order mark in front of a later line as the start of its first word; `libyaml` skips it
        // and then refuses the indentation. A private-use character stands for it, only where the text did not read.
        let mut tree = parsed.or_else(|error| {
            if !text.contains("\n\u{feff}") {
                return Err(error);
            }
            yamltree::Tree::parse(&text.replace("\n\u{feff}", "\n\u{e000}")).map_err(|_| error)
        })?;
        // semaphore walks a mapping or list tagged `!!null` as any other one
        tree.keep_tagged_null_collections();
        let doc = yamltree::read(&tree)?;
        let header = tree.written_at_root(["apiVersion", "kind"]);
        Ok((doc, tree.unknown_keys(), header))
    }
}

/// The rules of a list: a null item is no rule (the list of semaphore keeps no zero rule for it, a flag whose only rule is
/// null has no rules).
fn rules<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<Rule>>, D::Error> {
    Ok(
        Option::<Vec<Option<Rule>>>::deserialize(deserializer)?.map(|items| {
            let mut rules: Vec<Rule> = items.into_iter().flatten().collect();
            // kept as long as the flag is served: one rule must not hold the room of four
            rules.shrink_to_fit();
            rules
        }),
    )
}

/// The variations of a flag: the deserializer reads each value as a variation value (see `yamltree::VARIATIONS`).
fn variation_values<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Value>>, D::Error> {
    named_values::<D, false>(deserializer)
}

/// The metadata of a flag or a step: the deserializer reads each value as metadata (a timestamp is no string).
fn metadata_values<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Value>>, D::Error> {
    named_values::<D, true>(deserializer)
}

fn named_values<'de, D: serde::Deserializer<'de>, const METADATA: bool>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Value>>, D::Error> {
    struct Variations<const METADATA: bool>(BTreeMap<String, Value>);
    impl<'de, const METADATA: bool> Deserialize<'de> for Variations<METADATA> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct VariationsVisitor<const METADATA: bool>;
            impl<'de, const METADATA: bool> serde::de::Visitor<'de> for VariationsVisitor<METADATA> {
                type Value = Variations<METADATA>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a map")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Variations<METADATA>, A::Error> {
                    let mut out = BTreeMap::new();
                    while let Some((name, value)) = map.next_entry::<String, Value>()? {
                        out.insert(name, value);
                    }
                    Ok(Variations(out))
                }
            }
            let name = if METADATA {
                yamltree::METADATA
            } else {
                yamltree::VARIATIONS
            };
            deserializer.deserialize_struct(name, &[], VariationsVisitor::<METADATA>)
        }
    }
    Ok(Option::<Variations<METADATA>>::deserialize(deserializer)?.map(|v| v.0))
}
