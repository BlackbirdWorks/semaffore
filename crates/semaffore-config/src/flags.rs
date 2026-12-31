//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use yaml_serde::Value;

use crate::Header;
use crate::date::UtcTime;
use crate::error::{ConfigError, ReadFault};
use crate::rules::written_places;
use crate::schema;
use crate::segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
mod digest;
mod events;
mod json;
mod yamltree;

pub use yamltree::{MAX_FAULTS, UnknownKeys, WRITTEN_TWICE};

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
    #[serde(default, deserialize_with = "metadata_values")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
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
    #[serde(default, deserialize_with = "metadata_values")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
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
        let at = self.position(name)?;
        self.0.get(at).map(|(_, value)| value)
    }

    /// The place of a variation in the order of [`Self::iter`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    ///
    /// use semaffore_config::Variations;
    ///
    /// let variations = Variations::from(BTreeMap::from([("b".to_owned(), 2.into()), ("a".to_owned(), 1.into())]));
    /// assert_eq!(variations.position("b"), Some(1));
    /// assert_eq!(variations.position("c"), None);
    /// ```
    #[must_use]
    pub fn position(&self, name: &str) -> Option<usize> {
        self.0
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()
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
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Metadata;
    ///
    /// assert_eq!(Metadata::default().values().count(), 0);
    /// ```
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
        Self(fitted_entries(map))
    }
}

/// The metadata of a flag or a step: user data by name, written as JSON in the order of the names. Held as one list, as
/// [`Variations`] is.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
///
/// use semaffore_config::{Metadata, gojson};
///
/// let metadata = Metadata::from(BTreeMap::from([("team".to_owned(), "core".into())]));
/// assert_eq!(metadata.iter().count(), 1);
/// assert_eq!(gojson::to_vec(&metadata)?, br#"{"team":"core"}"#);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata(Box<[(String, Value)]>);

impl Metadata {
    /// The entries, in the order of the names.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    ///
    /// use semaffore_config::Metadata;
    ///
    /// let metadata = Metadata::from(BTreeMap::from([("b".to_owned(), 2.into()), ("a".to_owned(), 1.into())]));
    /// let names: Vec<&String> = metadata.iter().map(|(name, _)| name).collect();
    /// assert_eq!(names, ["a", "b"]);
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter().map(|(name, value)| (name, value))
    }

    /// The value of the entry `name`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Metadata;
    ///
    /// let mut metadata = Metadata::default();
    /// metadata.insert("team".to_owned(), "core".into());
    /// assert!(metadata.get("team").is_some() && metadata.get("owner").is_none());
    /// ```
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self.0.binary_search_by(|(held, _)| held.as_str().cmp(name));
        Some(&self.0.get(at.ok()?)?.1)
    }

    /// The values, in the order of the names.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Metadata;
    ///
    /// assert_eq!(Metadata::default().values().count(), 0);
    /// ```
    pub fn values(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().map(|(_, value)| value)
    }

    /// Set the entry `name`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Metadata, gojson};
    ///
    /// let mut metadata = Metadata::default();
    /// metadata.insert("team".to_owned(), "core".into());
    /// metadata.insert("owner".to_owned(), "growth".into());
    /// assert_eq!(gojson::to_vec(&metadata)?, br#"{"owner":"growth","team":"core"}"#);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn insert(&mut self, name: String, value: Value) {
        let mut entries: BTreeMap<String, Value> =
            std::mem::take(&mut self.0).into_iter().collect();
        entries.insert(name, value);
        *self = entries.into();
    }
}

impl From<BTreeMap<String, Value>> for Metadata {
    fn from(map: BTreeMap<String, Value>) -> Self {
        Self(fitted_entries(map))
    }
}

fn fitted_entries(map: BTreeMap<String, Value>) -> Box<[(String, Value)]> {
    map.into_iter()
        .map(|(name, mut value)| {
            fit(&mut value);
            (name, value)
        })
        .collect()
}

/// Give back the room for more entries that the reader left in `value`: it is held as long as the flag is served.
fn fit(value: &mut Value) {
    match value {
        Value::Mapping(entries) => {
            entries.values_mut().for_each(fit);
            entries.shrink_to_fit();
        }
        Value::Sequence(items) => {
            items.iter_mut().for_each(fit);
            items.shrink_to_fit();
        }
        Value::Tagged(tagged) => fit(&mut tagged.value),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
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
    /// assert_eq!(unknown.paths(), ["f.<name on line 4 column 3>"]);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        // the flag check of semaphore follows every alias before it decodes (`dto.decodeYAMLFlags`): 50 steps for each
        // byte, at least 5 and at most 25 million
        let steps = text.len().saturating_mul(50).clamp(5_000_000, 25_000_000);
        let (flags, unknown) = read_noting::<Self>(text, |tree| {
            tree.expands_within(steps)
                .then_some(())
                .ok_or(ConfigError::Read(ReadFault::Unchecked))
        })?;
        // the reader inserts one by one, which leaves the map nodes half empty; a collect fills them
        let flags = flags.map_or_else(BTreeMap::new, |flags| flags.0.into_iter().collect());
        Ok((Self(flags), unknown))
    }

    /// Each of `paths` (`flag.targeting[2].disable`, as [`Flags::read_faults`] tells one) with its place in a list
    /// counted as the flag check counts it: without the null items before it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "f:\n  targeting: [~, {variation: a}]\n";
    /// let paths = Flags::counted_places(text, vec!["f.targeting[1]".to_owned()]);
    /// assert_eq!(paths, ["f.targeting[0]"]);
    /// ```
    #[must_use]
    pub fn counted_places(text: &str, paths: Vec<String>) -> Vec<String> {
        let Ok(mut tree) = yamltree::Tree::parse(text) else {
            return paths;
        };
        tree.drop_repeated();
        let flags = tree.root_values();
        // each list is counted once, however many of its places are asked for
        let mut counts = yamltree::NullCounts::default();
        paths
            .into_iter()
            .map(|path| tree.without_null_items(&path, &flags, &mut counts))
            .collect()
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
        match yamltree::Tree::parse(text).ok() {
            Some(mut tree) => {
                // a repeated key has been told; the rest still has its lines
                tree.drop_repeated();
                tree.lines_of(places)
            }
            None => places.map(|_| None).collect(),
        }
    }

    /// Each `(flag, path)` path as the file writes it: a finding counts the places in a list without its null items.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "a:\n  targeting:\n    - null\n    - {query: x}\n";
    /// let paths = Flags::written_paths(text, [("a", "targeting[0]")].into_iter());
    /// assert_eq!(paths, ["targeting[1]"]);
    /// ```
    #[must_use]
    pub fn written_paths<'a>(
        text: &str,
        places: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Vec<String> {
        let tree = yamltree::Tree::parse(text).ok().map(|mut tree| {
            tree.drop_repeated();
            tree
        });
        let flags = tree.as_ref().map(yamltree::Tree::root_values);
        places
            .map(|(flag, path)| {
                let written = tree
                    .as_ref()
                    .zip(flags.as_ref())
                    .and_then(|(tree, flags)| tree.with_null_items(path, *flags.get(flag)?));
                written.unwrap_or_else(|| path.to_owned())
            })
            .collect()
    }

    /// The unknown keys of a flag file that does not decode, as far as the rest of it reads.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// assert_eq!(Flags::unknown_of("a: {disable: [1], extra: 1}\n").count(), 1);
    /// ```
    #[must_use]
    pub fn unknown_of(text: &str) -> UnknownKeys {
        yamltree::Tree::parse(text).map_or_else(
            |_| UnknownKeys::default(),
            |mut tree| {
                tree.drop_repeated();
                let Some(whole) = tree.whole() else {
                    return UnknownKeys::default();
                };
                let _ = yamltree::judge::<Self>(&mut tree, &whole);
                tree.unknown_keys()
            },
        )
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
        Self::read_each(text).1
    }

    /// Each flag decoded on its own: every flag that can be read, without the values that are refused, to be judged by
    /// the flag check, the key paths of those values, and the faults as [`Self::read_faults`] tells them, a value that only the flag check refuses
    /// among them.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let (flags, faults, lost) = Flags::read_each("a: {targeting: 1}\nb: {}\n");
    /// assert_eq!((flags.0.len(), faults.len()), (2, 1));
    /// assert_eq!(lost, ["a.targeting"]);
    /// ```
    #[must_use]
    pub fn read_each(text: &str) -> (Self, Vec<String>, Vec<String>) {
        let mut flags = BTreeMap::new();
        let mut lost = Vec::new();
        let none = |fault: String| (Self(BTreeMap::new()), vec![fault], Vec::new());
        let failed = |error: ConfigError| none(error.to_string());
        if yamltree::is_json(text)
            && let Err(error) = yamltree::Tree::parse_json(text)
        {
            return failed(error);
        }
        let mut tree = match yamltree::Tree::parse(text) {
            Ok(tree) => tree,
            Err(error) => return none(yamltree::whole_fault(text, &error)),
        };
        let repeats = tree.drop_repeated_under(schema::FLAG_FILE);
        let mut ignored = yamltree::Ignored::default();
        let mut faults = Vec::new();
        if let Some(parts) = tree.root_parts(false) {
            for (name, part) in parts {
                let judged = yamltree::judge::<Flag>(&mut tree, &part);
                tree.note_ignored(&part, &mut ignored);
                let mut flag = judged.value;
                let mut more = None;
                if !judged.faults.is_empty() && !judged.stop {
                    // the rules are those of every value that reads, however many are refused
                    let fields = yamltree::fields_of::<Flag>(&mut tree, &part);
                    let untold = fields.lost.len().saturating_sub(judged.faults.len());
                    more = judged
                        .more
                        .then(|| yamltree::more_faults(&part, untold.max(1)));
                    lost.extend(fields.lost.iter().map(|path| format!("{name}.{path}")));
                    flag = fields.value.or(flag);
                }
                faults.extend(judged.faults.into_iter().map(yamltree::fault_line));
                if let Some(flag) = flag {
                    flags.insert(name, flag);
                }
                faults.extend(more);
                if judged.stop {
                    break;
                }
            }
        } else if let Some(whole) = tree.whole() {
            let judged = yamltree::judge::<Self>(&mut tree, &whole);
            faults.extend(judged.faults.into_iter().map(yamltree::fault_line));
        }
        let faults = yamltree::after_repeats(&mut tree, repeats, &ignored, faults);
        (Self(flags), faults, lost)
    }
}

/// Read `T` from the first document of `text`, and the keys no field of `T` knows. `None` for a text without a
/// document.
fn read_noting<T: serde::de::DeserializeOwned>(
    text: &str,
    check: impl FnOnce(&yamltree::Tree) -> Result<(), ConfigError>,
) -> Result<(Option<T>, UnknownKeys), ConfigError> {
    // semaphore reads a JSON text with its JSON reader before its YAML reader, and the first refuses numbers out of range
    if yamltree::is_json(text) {
        yamltree::Tree::parse_json(text)?;
    }
    let tree = yamltree::Tree::parse(text)?;
    let doc = yamltree::read(&tree)?;
    check(&tree)?;
    Ok((doc, tree.unknown_keys()))
}

fn at_line(line: Option<usize>, error: &ConfigError) -> String {
    line.map_or_else(|| error.to_string(), |line| format!("line {line}: {error}"))
}

/// The definition with a stand-in for each value that is written and not read, so that the rules of what reads are
/// those of the file: a rule of a value's presence still holds, one of the value itself finds nothing wrong, and a mode
/// that does not read allows every setting of a dynamic segment.
fn standing_in(definition: &SegmentDefinition, lost: &[String]) -> SegmentDefinition {
    let mut stands = definition.clone();
    let text = || Some("x".to_owned());
    for path in lost {
        match path.as_str() {
            "name" => "x".clone_into(&mut stands.name),
            "connection" => stands.connection = text(),
            "members" => stands.members = Some(Vec::new()),
            "mode" => stands.mode = Some(Mode::Lookup),
            "key" => stands.key = text(),
            "layout" => stands.layout = Some(Layout::Set),
            "missingKey" => stands.missing_key = Some(MissingKey::NotMember),
            "onError" => stands.on_error = Some(SegmentOnError::NotMember),
            "version" => stands.version = Some(no_version()),
            "version.value" => stands.version.get_or_insert_with(no_version).value = text(),
            "version.key" => stands.version.get_or_insert_with(no_version).key = text(),
            "lru" => stands.lru = Some(NO_LRU),
            _ => {}
        }
    }
    stands
}

const fn no_version() -> SegmentVersion {
    SegmentVersion {
        value: None,
        key: None,
        interval: None,
    }
}

const NO_LRU: SegmentLru = SegmentLru {
    max_entries: None,
    shards: None,
    ttl: None,
    negative_ttl: None,
    enabled: None,
    hold: None,
};

/// The broken rules of one definition, [`MAX_FAULTS`] at most and then how many more there are.
fn definition_rules(
    tree: &yamltree::Tree,
    part: &yamltree::Part,
    index: usize,
    definition: &SegmentDefinition,
    places: &BTreeMap<String, Vec<usize>>,
) -> Vec<String> {
    let own = format!("segments[{index}]");
    let (rules, more) = definition.faults(index);
    let mut lines: Vec<String> = rules
        .into_iter()
        .filter_map(|error| {
            let ConfigError::Invalid { path, .. } = &error else {
                return None;
            };
            let below = path.strip_prefix(&own).unwrap_or(path);
            let below = below.strip_prefix('.').unwrap_or(below);
            // a list there may lack the elements that are not read
            let at = written_places(&format!("{own}.{below}"), places);
            let at = at.strip_prefix(&own).unwrap_or(&at);
            let at = at.strip_prefix('.').unwrap_or(at);
            Some(written_places(
                &at_line(tree.line_in(part, at), &error),
                places,
            ))
        })
        .collect();
    if more > 0 {
        lines.push(format!("{own}: {more} more broken rules are not told"));
    }
    lines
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

    /// Every fault of a segments file, each key and definition judged on its own: what does not decode and every
    /// broken rule of what does, with its key path and line, never a value.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: B, members: [u]}\n  - {name: b, members: 2}\n";
    /// assert_eq!(SegmentsDocument::read_faults(text).len(), 2);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        let mut tree = match Self::tree(text) {
            Ok(tree) => tree,
            Err(error) => return vec![yamltree::whole_fault(text, &error)],
        };
        let repeats = tree.drop_repeated_under(schema::SEGMENTS_FILE);
        let mut ignored = yamltree::Ignored::default();
        let faults = Self::value_faults(&mut tree, &mut ignored);
        yamltree::after_repeats(&mut tree, repeats, &ignored, faults)
    }

    /// The faults of [`Self::read_faults`] beside the repeated keys, and the paths of the keys that are ignored.
    fn value_faults(tree: &mut yamltree::Tree, ignored: &mut yamltree::Ignored) -> Vec<String> {
        let mut faults = Vec::new();
        let root = tree.root_parts(true);
        if root.is_none()
            && let Some(whole) = tree.whole()
        {
            let judged = yamltree::judge::<Self>(tree, &whole);
            if !judged.faults.is_empty() {
                faults.extend(judged.faults.into_iter().map(yamltree::fault_line));
                return faults;
            }
        }
        let mut header: Header = tree.written_at_root(["apiVersion", "kind"]);
        let mut refused = [false; 2];
        let mut list = None;
        for (name, part) in root.unwrap_or_default() {
            match name.as_str() {
                "apiVersion" | "kind" => {
                    let judged = yamltree::judge::<Option<String>>(tree, &part);
                    if let Some(refused) = refused.get_mut(usize::from(name == "kind")) {
                        *refused = !judged.faults.is_empty();
                    }
                    faults.extend(judged.faults.into_iter().map(yamltree::fault_line));
                }
                "segments" => list = Some(part),
                _ => ignored.add_key(name),
            }
        }
        for (value, refused) in header.iter_mut().zip(refused) {
            if refused {
                *value = None;
            }
        }
        for error in Self::header_faults(&header) {
            let ConfigError::Invalid { path, .. } = &error else {
                continue;
            };
            if refused.get(usize::from(path == "kind")) != Some(&true) {
                faults.push(at_line(tree.root_key_line(path), &error));
            }
        }
        let Some(list) = list else {
            return faults;
        };
        let Some(items) = tree.item_parts(&list) else {
            let judged = yamltree::judge::<Option<Vec<Value>>>(tree, &list);
            faults.extend(judged.faults.into_iter().map(yamltree::fault_line));
            return faults;
        };
        for (index, part) in items.iter().enumerate() {
            if Self::definition_faults(tree, (index, part), ignored, &mut faults) {
                break;
            }
        }
        faults
    }

    /// The faults of one definition of the list; true when nothing after it can be judged.
    fn definition_faults(
        tree: &mut yamltree::Tree,
        (index, part): (usize, &yamltree::Part),
        ignored: &mut yamltree::Ignored,
        faults: &mut Vec<String>,
    ) -> bool {
        let judged = yamltree::judge::<SegmentDefinition>(tree, part);
        tree.note_ignored(part, ignored);
        let refused = !judged.faults.is_empty();
        let lines: Vec<String> = judged
            .faults
            .into_iter()
            .map(yamltree::fault_line)
            .collect();
        // the rules are those of every field that reads, whatever another one is refused for
        let mut untold = 0;
        let (read, places) = if !refused || judged.stop {
            (judged.value, BTreeMap::new())
        } else {
            let fields = yamltree::fields_of::<SegmentDefinition>(tree, part);
            untold = fields.lost.len().saturating_sub(lines.len());
            let read = fields.value;
            (
                read.map(|read| standing_in(&read, &fields.lost)),
                fields.places,
            )
        };
        if let Some(definition) = &read {
            let own = format!("segments[{index}]");
            let places = places
                .into_iter()
                .map(|(list, kept)| (format!("{own}.{list}"), kept))
                .collect();
            faults.extend(definition_rules(tree, part, index, definition, &places));
        }
        faults.extend(lines);
        if judged.more {
            faults.push(yamltree::more_faults(part, untold.max(1)));
        }
        judged.stop
    }

    /// The definitions that can be read, broken rules or not, of a file that may not load: each with its place in the
    /// list and the line of its `connection`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// let text = "segments:\n  - {name: B, connection: main}\n  - no definition\n";
    /// assert_eq!(SegmentsDocument::sound_definitions(text).len(), 1);
    /// ```
    #[must_use]
    pub fn sound_definitions(text: &str) -> Vec<(usize, Option<usize>, SegmentDefinition)> {
        let Ok(mut tree) = Self::tree(text) else {
            return Vec::new();
        };
        tree.drop_repeated();
        let list = tree
            .root_parts(true)
            .into_iter()
            .flatten()
            .find(|(name, _)| name == "segments");
        let items = list.and_then(|(_, list)| tree.item_parts(&list));
        let mut read = Vec::new();
        for (index, part) in items.unwrap_or_default().iter().enumerate() {
            let line = tree.line_in(part, "connection");
            let judged = yamltree::judge::<SegmentDefinition>(&mut tree, part);
            let definition = if !judged.faults.is_empty() && !judged.stop {
                yamltree::fields_of::<SegmentDefinition>(&mut tree, part).value
            } else {
                judged.value
            };
            read.extend(definition.map(|definition| (index, line, definition)));
            if judged.stop {
                break;
            }
        }
        read
    }

    /// The unknown keys of a segments file that does not load, as far as it reads.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::SegmentsDocument;
    ///
    /// assert_eq!(SegmentsDocument::unknown_of("segments:\n  - {name: B, extra: 1}\n").count(), 1);
    /// ```
    #[must_use]
    pub fn unknown_of(text: &str) -> UnknownKeys {
        Self::tree(text).map_or_else(
            |_| UnknownKeys::default(),
            |mut tree| {
                tree.drop_repeated();
                let Some(whole) = tree.whole() else {
                    return UnknownKeys::default();
                };
                let _ = yamltree::judge::<Self>(&mut tree, &whole);
                tree.unknown_keys()
            },
        )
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
) -> Result<Option<Metadata>, D::Error> {
    Ok(named_values::<D, true>(deserializer)?.map(Metadata::from))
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
