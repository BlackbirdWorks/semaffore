//! The flag file (port of `flagspec.Flags` and `flagspec.Flag`). The reader is forward compatible: keys it does not
//! know are ignored, as semaphore reports them without failing.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::date::UtcTime;
use crate::error::ConfigError;
use crate::{UnknownKeys, yaml};
mod digest;
mod json;
mod percentages;
pub use percentages::Percentages;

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
    pub name: Option<Box<str>>,
    /// Query in the rule language, kept as text until the parser exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<Box<str>>,
    /// Fixed variation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variation: Option<Box<str>>,
    /// Percentages by variation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percentage: Option<Percentages>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variations: Option<Variations>,
    /// Targeting.
    #[serde(default, deserialize_with = "rules")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targeting: Option<Box<[Rule]>>,
    /// Bucketing key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucketing_key: Option<Box<str>>,
    /// Default rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_rule: Option<Rule>,
    /// Experimentation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experimentation: Option<Box<Experimentation>>,
    /// Steps written inside a step: semaphore reads them and writes them back, and no evaluation uses them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_rollout: Option<Box<[Self]>>,
    /// Track events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_events: Option<bool>,
    /// Disable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disable: Option<bool>,
    /// Version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<Box<str>>,
    /// Metadata (user data by nature).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
    /// A step cannot change the span attributes of a flag: one that has the block is refused.
    #[serde(skip_serializing)]
    pub span_attributes: Option<Box<FlagSpanAttributes>>,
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
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub request_headers: Vec<String>,
    /// Metadata keys.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    variations: Option<Variations>,
    /// Targeting rules.
    #[serde(default, deserialize_with = "rules")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targeting: Option<Box<[Rule]>>,
    /// Bucketing key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucketing_key: Option<Box<str>>,
    /// Default rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_rule: Option<Rule>,
    /// Experimentation window.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experimentation: Option<Box<Experimentation>>,
    /// Scheduled steps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_rollout: Option<Box<[ScheduledStep]>>,
    /// Track events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_events: Option<bool>,
    /// Disabled flag.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disable: Option<bool>,
    /// Version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<Box<str>>,
    /// Metadata (user data by nature).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
    /// Converter.
    #[serde(skip_serializing)]
    pub converter: Option<Box<str>>,
    /// Span attributes.
    #[serde(skip_serializing)]
    pub span_attributes: Option<Box<FlagSpanAttributes>>,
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
        let mut merged: BTreeMap<String, Value> =
            held.0.as_deref().into_iter().flatten().cloned().collect();
        merged.extend(changed.0.as_deref().into_iter().flatten().cloned());
        self.variations = Some(merged.into());
    }
}

/// The variations of a flag or a step: variation values by name, in the order of the names.
///
/// Held as one shared slice of the size of its entries; empty flags allocate nothing.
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
#[derive(Default, PartialEq, Eq, Deserialize)]
#[serde(from = "BTreeMap<String, Value>")]
pub struct Variations(Option<Arc<[(String, Value)]>>);

impl Clone for Variations {
    fn clone(&self) -> Self {
        Self(self.0.as_ref().map(Arc::clone))
    }
}

impl fmt::Debug for Variations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Variations")
            .field(&self.0.as_deref().unwrap_or(&[]))
            .finish()
    }
}

impl Variations {
    /// The slice of entries, empty when none are held.
    fn entries(&self) -> &[(String, Value)] {
        self.0.as_deref().unwrap_or(&[])
    }

    /// The value of a variation.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self.position(name)?;
        self.value_at(at)
    }

    /// The value at `index` in the order of [`Self::iter`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    ///
    /// use semaffore_config::Variations;
    ///
    /// let variations = Variations::from(BTreeMap::from([("b".to_owned(), 2.into()), ("a".to_owned(), 1.into())]));
    /// assert_eq!(variations.value_at(0), Some(&1.into()));
    /// assert_eq!(variations.value_at(2), None);
    /// ```
    #[must_use]
    pub fn value_at(&self, index: usize) -> Option<&Value> {
        self.entries().get(index).map(|(_, value)| value)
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
        self.entries()
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()
    }

    /// Whether a variation has this name.
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Names and values, in the order of the names.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Value)> {
        self.entries()
            .iter()
            .map(|(name, value)| (name.as_str(), value))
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
    pub fn values(&self) -> impl ExactSizeIterator<Item = &Value> {
        self.entries().iter().map(|(_, value)| value)
    }

    /// How many variations there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries().len()
    }

    /// Whether there is none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries().is_empty()
    }
}

impl From<BTreeMap<String, Value>> for Variations {
    fn from(map: BTreeMap<String, Value>) -> Self {
        // the order and the unique names of the map are what `get` searches by
        Self(fitted_entries(map))
    }
}

/// The metadata of a flag or a step: user data by name, written as JSON in the order of the names. Held as one shared
/// slice, as [`Variations`] is.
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
#[derive(Default, PartialEq, Eq, Deserialize)]
#[serde(from = "BTreeMap<String, Value>")]
pub struct Metadata(Option<Arc<[(String, Value)]>>);

impl Clone for Metadata {
    fn clone(&self) -> Self {
        Self(self.0.as_ref().map(Arc::clone))
    }
}

impl fmt::Debug for Metadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Metadata")
            .field(&self.0.as_deref().unwrap_or(&[]))
            .finish()
    }
}

impl Metadata {
    /// The slice of entries, empty when none are held.
    fn entries(&self) -> &[(String, Value)] {
        self.0.as_deref().unwrap_or(&[])
    }

    /// Whether there is no entry.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Metadata;
    ///
    /// assert!(Metadata::default().is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries().is_empty()
    }

    /// The value of the entry `name`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    ///
    /// use semaffore_config::Metadata;
    ///
    /// let metadata = Metadata::from(BTreeMap::from([("team".to_owned(), "core".into())]));
    /// assert_eq!(metadata.get("team"), Some(&"core".into()));
    /// assert_eq!(metadata.get("owner"), None);
    /// ```
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let at = self
            .entries()
            .binary_search_by(|(held, _)| held.as_str().cmp(name))
            .ok()?;
        self.entries().get(at).map(|(_, value)| value)
    }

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
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&String, &Value)> {
        self.entries().iter().map(|(name, value)| (name, value))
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
    pub fn values(&self) -> impl ExactSizeIterator<Item = &Value> {
        self.entries().iter().map(|(_, value)| value)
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
        let mut entries: BTreeMap<String, Value> = self
            .0
            .take()
            .as_deref()
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        entries.insert(name, value);
        *self = entries.into();
    }
}

impl From<BTreeMap<String, Value>> for Metadata {
    fn from(map: BTreeMap<String, Value>) -> Self {
        Self(fitted_entries(map))
    }
}

fn fitted_entries(map: BTreeMap<String, Value>) -> Option<Arc<[(String, Value)]>> {
    if map.is_empty() {
        return None;
    }
    let entries: Arc<[(String, Value)]> = map
        .into_iter()
        .map(|(mut name, mut value)| {
            name.shrink_to_fit();
            fit(&mut value);
            (name, value)
        })
        .collect();
    Some(entries)
}

/// Give back the room for more items that the reader left in `value`: it is held as long as the flag is served.
fn fit(value: &mut Value) {
    match value {
        Value::Object(entries) => entries.values_mut().for_each(fit),
        Value::Array(items) => {
            items.iter_mut().for_each(fit);
            items.shrink_to_fit();
        }
        Value::String(text) => text.shrink_to_fit(),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// A flag file: flag key to flag, no header. Keys keep their source text (`on`, `123`, `2024-01-01`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
#[non_exhaustive]
pub struct Flags(pub BTreeMap<String, Flag>);

impl Flags {
    /// Read a YAML or JSON flag file, and tell the keys that no flag field knows ([`UnknownKeys`]: their number and
    /// the first paths, as `flag.targeting[0].<name not shown>`, never a value). Such a key is not an error: the file is
    /// served without it. A text that is JSON as a whole is read as JSON, unless a name
    /// is written twice in it or a value has another type than its field: the YAML reader then judges it.
    ///
    /// # Errors
    /// [`ConfigError::Yaml`] when the text does not fit the model, with the line and column and never a value.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  extra: 1\n";
    /// let (flags, unknown) = Flags::from_yaml_noting(text)?;
    /// assert!(flags.0.contains_key("f"));
    /// assert_eq!(unknown.paths(), ["f.<name not shown>"]);
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        let (flags, unknown) = match yaml::from_json_noting::<Option<Self>>(text) {
            Some(read) => read,
            None => yaml::from_str_noting::<Option<Self>>(text)?,
        };
        // the reader inserts one by one, which leaves the map nodes half empty; a collect fills them
        let flags = flags.map_or_else(BTreeMap::new, |flags| flags.0.into_iter().collect());
        Ok((Self(flags), unknown))
    }

    /// The line where the definition of each named flag starts, from 1; `None` for a text that does not read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Flags;
    ///
    /// let text = "a:\n  disable: true\n";
    /// assert_eq!(Flags::lines_of(text, ["a", "b"].into_iter()), [Some(1), None]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(text: &str, flags: impl Iterator<Item = &'a str>) -> Vec<Option<usize>> {
        // the line of the key, where the flag's definition starts
        type Definitions =
            HashMap<serde_saphyr::Spanned<String>, serde_saphyr::Spanned<IgnoredAny>>;
        let lines: BTreeMap<String, Option<usize>> = yaml::from_str::<Option<Definitions>>(text)
            .ok()
            .flatten()
            .unwrap_or_default()
            .into_keys()
            .map(|key| {
                let line = yaml::line_of(&key);
                (key.value, line)
            })
            .collect();
        flags
            .map(|flag| lines.get(flag).copied().flatten())
            .collect()
    }
}

/// The rules of a list: a null item is no rule (the list of semaphore keeps no zero rule for it, a flag whose only rule is
/// null has no rules).
fn rules<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<[Rule]>>, D::Error> {
    // the boxed slice is held as long as the flag is served, with no room to spare
    Ok(Option::<Vec<Option<Rule>>>::deserialize(deserializer)?
        .map(|items| items.into_iter().flatten().collect()))
}
