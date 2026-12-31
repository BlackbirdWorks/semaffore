//! The language neutral scenarios of `provider_tests/ofrep-scenarios`, and what an SDK surfaces for each.

use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::{Map, Value, json};

use crate::driver::{Details, Type};

/// The flags the scenarios are written for.
pub(crate) const FLAGS: &str =
    include_str!("../../../../provider_tests/ofrep-scenarios/store/flags/integration.yaml");
const SCENARIOS: &str = include_str!("../../../../provider_tests/ofrep-scenarios/scenarios.json");

/// The flags of the GO Feature Flag provider suites, and what they are asked.
const GOFF_FLAGS: &str = include_str!("../../../../provider_tests/flags.yaml");
const GOFF_SCENARIOS: &str = include_str!("../../../../provider_tests/flags-scenarios.json");

/// A scenario. An unknown field fails to load, so every expectation of the data is either checked by a row or one of the
/// fields named `_`, which are those no SDK shows; `provider_scenarios.rs` checks each of those on the wire. Also unseen:
/// a remote SDK drops an object, list or null in metadata itself, so for those keys of `absentMetadata`
/// its row cannot tell whether the relay left them out.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Scenario {
    /// Its name.
    pub(crate) name: String,
    /// The flag it asks for.
    pub(crate) flag: String,
    /// The type it is asked as, when the answer does not tell.
    #[serde(rename = "type")]
    pub(crate) evaluate_as: Option<Type>,
    /// The evaluation context.
    pub(crate) context: Value,
    /// What the relay answers.
    body: Body,
    /// Metadata entries the answer holds.
    #[serde(default)]
    pub(crate) metadata: Map<String, Value>,
    /// Metadata entries it does not hold.
    #[serde(default)]
    pub(crate) absent_metadata: Vec<String>,
    /// The HTTP status: an SDK shows the error code, not the status.
    #[serde(default, rename = "status")]
    _status: IgnoredAny,
    /// The bulk item: only the web SDK asks in bulk, and it shows an omitted or a failed item as it shows the single
    /// answer of the scenario.
    #[serde(default, rename = "bulk")]
    _bulk: IgnoredAny,
    /// Fields the answer does not have. An absent value is seen: the SDK gives the code default, which `want` expects
    /// of a body with no value. An absent reason is not: the SDK names `ERROR` itself.
    #[serde(default, rename = "absent")]
    _absent: IgnoredAny,
    /// Not an expectation: who relies on the scenario.
    #[serde(default, rename = "source")]
    _source: IgnoredAny,
    /// Not an expectation: why it is so.
    #[serde(default, rename = "basis")]
    _basis: IgnoredAny,
}

/// The fields of the answer.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Body {
    /// The flag key: the details of a driver have none.
    #[serde(default, rename = "key")]
    _key: IgnoredAny,
    value: Option<Value>,
    #[serde(default)]
    variant: String,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    error_code: String,
}

#[derive(Deserialize)]
struct File {
    scenarios: Vec<Scenario>,
}

/// Every scenario parsed once per test.
pub(crate) struct Catalog {
    all: Vec<Scenario>,
}

impl Catalog {
    /// Parse the embedded scenario files once.
    pub(crate) fn load() -> Self {
        let all = [SCENARIOS, GOFF_SCENARIOS]
            .into_iter()
            .flat_map(|text| serde_json::from_str::<File>(text).unwrap().scenarios)
            .collect();
        Self { all }
    }

    /// The scenarios of the feature.
    pub(crate) fn scenarios(&self, feature: Feature) -> Vec<Scenario> {
        self.all
            .iter()
            .filter(|scenario| {
                feature
                    .prefixes()
                    .iter()
                    .any(|prefix| scenario.name.starts_with(prefix))
            })
            .cloned()
            .collect()
    }

    /// The scenarios that no feature or more than one takes.
    pub(crate) fn unsorted(&self) -> Vec<String> {
        self.all
            .iter()
            .filter(|scenario| {
                let takers = FEATURES.iter().filter(|feature| {
                    feature
                        .prefixes()
                        .iter()
                        .any(|prefix| scenario.name.starts_with(prefix))
                });
                takers.count() != 1
            })
            .map(|scenario| scenario.name.clone())
            .collect()
    }
}

/// The feature that a group of scenarios is about, told by the start of their names.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Feature {
    /// Flags with no rule.
    Static,
    /// Targeting rules.
    Targeting,
    /// Percentage and progressive rollouts.
    Rollout,
    /// A rollout with no targeting key, or an empty one.
    TargetingKeyMissing,
    /// A rollout with a targeting key that is not text.
    TargetingKeyNumber,
    /// Scheduled rollouts.
    Scheduled,
    /// Disabled flags.
    Disabled,
    /// Flag metadata.
    Metadata,
    /// A flag that is not there.
    FlagNotFound,
    /// A targeting match of each type.
    GoffTypes,
    /// A disabled flag of each type.
    GoffDisabled,
    /// A version rule and a rule on the context the relay adds.
    GoffRules,
}

impl Feature {
    const fn prefixes(self) -> &'static [&'static str] {
        match self {
            Self::Static => &["static "],
            Self::Targeting => &["targeting "],
            Self::Rollout => &[
                "percentage rollout",
                "rule with a percentage",
                "progressive ",
            ],
            Self::TargetingKeyMissing => &["rollout without", "rollout with an empty"],
            Self::TargetingKeyNumber => &["rollout with a targeting key that is"],
            Self::Scheduled => &["scheduled "],
            Self::Disabled => &["disabled "],
            Self::Metadata => &["flag metadata"],
            Self::FlagNotFound => &["flag not found"],
            Self::GoffTypes => &["goff types "],
            Self::GoffDisabled => &["goff disabled "],
            Self::GoffRules => &["goff rules "],
        }
    }

    /// The flag file the scenarios of the feature are written for.
    pub(crate) const fn flags(self) -> &'static str {
        match self {
            Self::GoffTypes | Self::GoffDisabled | Self::GoffRules => GOFF_FLAGS,
            Self::Static
            | Self::Targeting
            | Self::Rollout
            | Self::TargetingKeyMissing
            | Self::TargetingKeyNumber
            | Self::Scheduled
            | Self::Disabled
            | Self::Metadata
            | Self::FlagNotFound => FLAGS,
        }
    }
}

/// Every feature, to check that no scenario is left out of the table.
const FEATURES: [Feature; 12] = [
    Feature::Static,
    Feature::Targeting,
    Feature::Rollout,
    Feature::TargetingKeyMissing,
    Feature::TargetingKeyNumber,
    Feature::Scheduled,
    Feature::Disabled,
    Feature::Metadata,
    Feature::FlagNotFound,
    Feature::GoffTypes,
    Feature::GoffDisabled,
    Feature::GoffRules,
];

impl Scenario {
    /// The type the scenario is evaluated as: that of its value, or the one its flag key names.
    pub(crate) fn kind(&self) -> Type {
        if let Some(kind) = self.evaluate_as {
            return kind;
        }
        match &self.body.value {
            Some(Value::Bool(_)) => Type::Boolean,
            Some(Value::String(_)) => Type::String,
            Some(Value::Number(number)) if number.is_i64() => Type::Integer,
            Some(Value::Number(_)) => Type::Float,
            Some(_) => Type::Object,
            None if self.flag.ends_with("_string") => Type::String,
            None => Type::Boolean,
        }
    }

    /// A default that differs from what the scenario expects, so that a default is told from an answer.
    pub(crate) fn default_value(&self) -> Value {
        match self.kind() {
            Type::Boolean => json!(self.body.value != Some(json!(true))),
            Type::String => json!("the-default"),
            Type::Integer => json!(-1),
            Type::Float => json!(-1.5),
            Type::Object => json!({"default": true}),
        }
    }

    /// What the SDK shows of the relay's answer: an error gives the default with reason `ERROR`, an answer with no
    /// value (a disabled flag) the default with the reason of the answer.
    pub(crate) fn want(&self) -> Details {
        let body = &self.body;
        let reason = if body.error_code.is_empty() {
            body.reason.clone()
        } else {
            "ERROR".to_owned()
        };
        Details {
            value: body.value.clone().unwrap_or_else(|| self.default_value()),
            variant: body.variant.clone(),
            reason,
            error_code: body.error_code.clone(),
            ..Details::default()
        }
    }
}
