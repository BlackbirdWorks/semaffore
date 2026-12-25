//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use yaml_serde::Value;

use crate::Header;
use crate::date::UtcTime;
use crate::error::ConfigError;
use crate::segments::SegmentsDocument;
mod events;
mod json;
mod yamltree;

pub use yamltree::UnknownKeys;

/// What a rule does when its query fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnError {
    /// Skip the rule.
    Skip,
    /// Count it as a match.
    Match,
}

/// One end of a progressive rollout.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressiveRolloutStep {
    /// Variation reached.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variation: Option<String>,
    /// Percentage reached.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percentage: Option<f64>,
    /// Date reached.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date: Option<UtcTime>,
}

/// A rule ramped from an initial to an end step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressiveRollout {
    /// Start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial: Option<ProgressiveRolloutStep>,
    /// End.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<ProgressiveRolloutStep>,
}

/// A targeting rule or the default rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Rule {
    /// Name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Query in the rule language, kept as text until the parser exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Fixed variation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variation: Option<String>,
    /// Percentages by variation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percentage: Option<BTreeMap<String, f64>>,
    /// Progressive rollout.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progressive_rollout: Option<Box<ProgressiveRollout>>,
    /// Disabled rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disable: Option<bool>,
    /// Query failure behaviour.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_error: Option<OnError>,
}

/// A time window for an experiment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Experimentation {
    /// Start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<UtcTime>,
    /// End.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<UtcTime>,
}

/// Fields of a flag changed at a date.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ScheduledStep {
    /// Variations (flag values, free by nature).
    #[serde(default, deserialize_with = "variations")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variations: Option<Variations>,
    /// Targeting.
    #[serde(default, deserialize_with = "rules")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucketing_key: Option<String>,
    /// Default rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_rule: Option<Rule>,
    /// Experimentation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experimentation: Option<Experimentation>,
    /// Steps written inside a step: semaphore reads them and writes them back, and no evaluation uses them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_rollout: Option<Vec<Self>>,
    /// Track events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_events: Option<bool>,
    /// Disable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disable: Option<bool>,
    /// Version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Metadata (user data by nature).
    #[serde(
        default,
        deserialize_with = "metadata_values",
        serialize_with = "json::metadata"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
    /// A step cannot change the span attributes of a flag: one that has the block is refused.
    #[serde(skip_serializing)]
    pub span_attributes: Option<FlagSpanAttributes>,
    /// When it applies.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date: Option<UtcTime>,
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
///
/// It is written as JSON byte for byte as semaphore writes it (with [`crate::gojson`]): the fields are in the order of
/// semaphore's, and the settings of the relay alone (`converter`, `spanAttributes`) are left out.
///
/// # Examples
///
/// ```
/// use semaffore_config::{Flags, gojson};
///
/// let flags = Flags::from_yaml_noting("f: {disable: true, variations: {b: 2.0, a: 1}}")?.0;
/// let text = gojson::to_vec(&flags.0["f"])?;
/// assert_eq!(text, br#"{"variations":{"a":1,"b":2},"disable":true}"#);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Flag {
    /// Variation values by name (flag values, free by nature).
    #[serde(default, deserialize_with = "variations")]
    #[serde(skip_serializing_if = "Option::is_none")]
    variations: Option<Variations>,
    /// Targeting rules.
    #[serde(default, deserialize_with = "rules")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targeting: Option<Vec<Rule>>,
    /// Bucketing key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucketing_key: Option<String>,
    /// Default rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_rule: Option<Rule>,
    /// Experimentation window.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experimentation: Option<Experimentation>,
    /// Scheduled steps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_rollout: Option<Vec<ScheduledStep>>,
    /// Track events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_events: Option<bool>,
    /// Disabled flag.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disable: Option<bool>,
    /// Version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Metadata (user data by nature).
    #[serde(
        default,
        deserialize_with = "metadata_values",
        serialize_with = "json::metadata"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, Value>>,
    /// Converter.
    #[serde(skip_serializing)]
    pub converter: Option<String>,
    /// Span attributes.
    #[serde(skip_serializing)]
    pub span_attributes: Option<FlagSpanAttributes>,
}

impl Flag {
    /// The variation values by name; `None` for a flag that writes none.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}}")?.0;
    /// let variations = flags.0.get("f").and_then(|flag| flag.variations());
    /// assert!(variations.is_some_and(|all| all.contains_key("a")));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub const fn variations(&self) -> Option<&Variations> {
        self.variations.as_ref()
    }

    /// Whether both flags say the same (semaphore `SameDefinition`). The converter is no part of it: no flag of the
    /// relay reads it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "f: {disable: true}\ng: {disable: true, spanAttributes: {flagMetadata: [team]}}";
    /// let flags = Flags::from_yaml_noting(text)?.0;
    /// assert!(!flags.0["f"].same_definition(&flags.0["g"]));
    /// assert!(flags.0["f"].same_for_clients(&flags.0["g"]));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn same_definition(&self, other: &Self) -> bool {
        self.span_attributes == other.span_attributes && self.same_for_clients(other)
    }

    /// [`Self::same_definition`] as a client sees it: the span attributes, which only the relay reads, are left out
    /// (semaphore `SameForClients`).
    #[must_use]
    pub fn same_for_clients(&self, other: &Self) -> bool {
        // every field is named, so a new one is looked at here
        let Self {
            variations,
            targeting,
            bucketing_key,
            default_rule,
            experimentation,
            scheduled_rollout,
            track_events,
            disable,
            version,
            metadata,
            converter: _,
            span_attributes: _,
        } = self;
        *variations == other.variations
            && *targeting == other.targeting
            && *bucketing_key == other.bucketing_key
            && *default_rule == other.default_rule
            && *experimentation == other.experimentation
            && *scheduled_rollout == other.scheduled_rollout
            && *track_events == other.track_events
            && *disable == other.disable
            && *version == other.version
            && *metadata == other.metadata
    }

    /// Set the variations that `changed` names; the other ones stay (a step of a scheduled rollout).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let flags = Flags::from_yaml_noting("f: {variations: {a: 1}}\ng: {variations: {b: 2}}")?.0;
    /// let mut flag = flags.0["f"].clone();
    /// if let Some(changed) = flags.0["g"].variations() {
    ///     flag.overlay_variations(changed);
    /// }
    /// assert_eq!(flag.variations().map(|all| all.len()), Some(2));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn overlay_variations(&mut self, changed: &Variations) {
        let held = self.variations.take().unwrap_or_default();
        let mut merged: BTreeMap<String, Value> = held.0.into_iter().collect();
        merged.extend(changed.0.iter().cloned());
        self.variations = Some(merged.into());
    }
}

/// The variations of a flag or a step: variation values by name, in the order of the names. Held as one list of the
/// size of its entries: a map takes room for eleven of them in each flag.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
///
/// use semaffore_config::Variations;
///
/// let variations = Variations::from(BTreeMap::from([("on".to_owned(), true.into())]));
/// assert_eq!(variations.get("on").and_then(|value| value.as_bool()), Some(true));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Variations(Box<[(String, Value)]>);

impl Variations {
    /// The value of a variation.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self
            .0
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()?;
        self.0.get(at).map(|(_, value)| value)
    }

    /// Whether a variation has this name.
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Names and values, in the order of the names.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// The values, in the order of the names.
    pub fn values(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().map(|(_, value)| value)
    }

    /// How many variations there are.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there is none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<BTreeMap<String, Value>> for Variations {
    fn from(map: BTreeMap<String, Value>) -> Self {
        // the order and the unique names of the map are what `get` searches by
        Self(map.into_iter().collect())
    }
}

/// A flag file: flag key to flag, no header. Keys keep their source text (`on`, `123`, `2024-01-01`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
#[non_exhaustive]
pub struct Flags(pub BTreeMap<String, Flag>);

impl Flags {
    /// Read a YAML flag file, and tell the keys that no flag field knows ([`UnknownKeys`]: their number and the first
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

    /// The line each flag of a flag file starts on, from 1; empty when the text does not read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// assert_eq!(Flags::lines("a:\n  disable: true\nb: {}\n").get("b"), Some(&3));
    /// ```
    #[must_use]
    pub fn lines(text: &str) -> BTreeMap<String, usize> {
        yamltree::Tree::parse(text).map_or_else(|_| BTreeMap::new(), |tree| tree.root_lines())
    }

    /// The line of each `(flag, path)`, as [`Self::lines`] counts them: the line of the rule or step the path names,
    /// of the flag when the file writes no such part.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "a:\n  targeting:\n    - query: x\n";
    /// assert_eq!(Flags::lines_of(text, [("a", "targeting[0]")].into_iter()), [Some(3)]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(
        text: &str,
        places: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Vec<Option<usize>> {
        let tree = yamltree::Tree::parse(text).ok();
        places
            .map(|(flag, path)| tree.as_ref()?.line_of(flag, path))
            .collect()
    }

    /// Every fault of a flag file that does not decode, each as `path: what at line N`, never a value. A text that is
    /// not YAML has the one fault of its reader. Empty for a file that decodes.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let faults = Flags::read_faults("a: {targeting: 1}\nb: {disable: [1]}\n");
    /// assert_eq!(faults, ["a.targeting: decode error at line 1", "b.disable: decode error at line 2"]);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        if yamltree::is_json(text)
            && let Err(error) = yamltree::Tree::parse_json(text)
        {
            return vec![error.to_string()];
        }
        match yamltree::Tree::parse(text) {
            Ok(mut tree) => yamltree::faults::<Self>(&mut tree),
            Err(error) => vec![error.to_string()],
        }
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

/// Stands for a byte order mark in front of a line: the last private-use character.
const STAND_IN: &str = "\u{10fffd}";

impl SegmentsDocument {
    /// The segments file read as a flag file is: one reading of the text for the typed fields, the merge keys and the
    /// unknown keys. It lives here because the reader is private to this module.
    pub(crate) fn read_document(
        text: &str,
    ) -> Result<(Option<Self>, UnknownKeys, Header), ConfigError> {
        let tree = Self::tree(text)?;
        let doc = yamltree::read(&tree)?;
        let header = tree.written_at_root(["apiVersion", "kind"]);
        Ok((doc, tree.unknown_keys(), header))
    }

    /// Every fault of a segments file that does not decode, as [`Flags::read_faults`] tells those of a flag file; of
    /// one that decodes, every broken rule of every definition.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// let text = "kind: Segments\nsegments:\n  - {name: [1]}\n  - {name: b, members: 2}\n";
    /// assert_eq!(SegmentsDocument::read_faults(text).len(), 2);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        match Self::tree(text) {
            Ok(mut tree) => {
                let faults = yamltree::faults::<Self>(&mut tree);
                if faults.is_empty() {
                    Self::broken_rules(text)
                } else {
                    // `tree` now holds the document without the values it refused
                    let rules = Self::rules_beside(&tree, &faults);
                    faults.into_iter().chain(rules).collect()
                }
            }
            Err(error) => vec![error.to_string()],
        }
    }

    /// The rules broken beside the faults of words (`mode`, `layout`, `missingKey`, `onError`): semaphore keeps those
    /// as text and judges them with its other rules, so they hide none. Nothing when another value did not decode.
    fn rules_beside(tree: &yamltree::Tree, faults: &[String]) -> Vec<String> {
        let words = faults.iter().all(|fault| {
            fault.split_once(": ").is_some_and(|(path, _)| {
                [".mode", ".layout", ".missingKey", ".onError"]
                    .iter()
                    .any(|word| path.ends_with(word))
            })
        });
        if !words {
            return Vec::new();
        }
        let Ok(Some(doc)) = yamltree::read::<Self>(tree) else {
            return Vec::new();
        };
        let mut rules = Self::rules_of(&doc, &tree.written_at_root(["apiVersion", "kind"]));
        // without its mode a definition reads as a snapshot one, which would refuse the keys layout
        rules.retain(|rule| {
            !rule.split_once(".layout: ").is_some_and(|(seg, _)| {
                let mode = format!("{seg}.mode: ");
                faults.iter().any(|fault| fault.starts_with(&mode))
            })
        });
        rules
    }

    fn tree(text: &str) -> Result<yamltree::Tree, ConfigError> {
        let parsed = if yamltree::is_json(text) {
            yamltree::Tree::parse_json(text)
        } else {
            yamltree::Tree::parse(text)
        };
        // `yaml.v3` reads a byte order mark in front of a later line as the start of its first word; `libyaml` skips it
        // and then refuses the indentation. A private-use character stands for it, only where the text did not read and
        // does not hold that character itself, and the values read get their mark back.
        let mut tree = parsed.or_else(|error| {
            if !text.contains("\n\u{feff}") || text.contains(STAND_IN) {
                return Err(error);
            }
            let marked = text.replace("\n\u{feff}", &format!("\n{STAND_IN}"));
            let mut tree = yamltree::Tree::parse(&marked).map_err(|_| error)?;
            tree.restore(STAND_IN, "\u{feff}");
            Ok(tree)
        })?;
        // semaphore walks a mapping or list tagged `!!null` as any other one
        tree.keep_tagged_null_collections();
        Ok(tree)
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
fn variations<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Variations>, D::Error> {
    Ok(named_values::<D, false>(deserializer)?.map(Variations::from))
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
    struct Named<const METADATA: bool>(BTreeMap<String, Value>);
    impl<'de, const METADATA: bool> Deserialize<'de> for Named<METADATA> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct NamedVisitor<const METADATA: bool>;
            impl<'de, const METADATA: bool> serde::de::Visitor<'de> for NamedVisitor<METADATA> {
                type Value = Named<METADATA>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a map")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Named<METADATA>, A::Error> {
                    let mut out = BTreeMap::new();
                    while let Some((name, value)) = map.next_entry::<String, Value>()? {
                        out.insert(name, value);
                    }
                    Ok(Named(out))
                }
            }
            let name = if METADATA {
                yamltree::METADATA
            } else {
                yamltree::VARIATIONS
            };
            deserializer.deserialize_struct(name, &[], NamedVisitor::<METADATA>)
        }
    }
    Ok(Option::<Named<METADATA>>::deserialize(deserializer)?.map(|v| v.0))
}
