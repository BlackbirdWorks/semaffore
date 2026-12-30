//! The language neutral scenarios of `provider_tests/ofrep-scenarios`, and what an SDK surfaces for each.

use std::sync::LazyLock;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::driver::{Details, Type};

/// The flags the scenarios are written for.
pub(crate) const FLAGS: &str =
    include_str!("../../../../provider_tests/ofrep-scenarios/store/flags/integration.yaml");
const SCENARIOS: &str = include_str!("../../../../provider_tests/ofrep-scenarios/scenarios.json");

/// The flags of the GO Feature Flag provider suites, and what they are asked.
const GOFF_FLAGS: &str = include_str!("../../../../provider_tests/flags.yaml");
const GOFF_SCENARIOS: &str = include_str!("../../../../provider_tests/flags-scenarios.json");

/// The fields of a scenario that an SDK can show.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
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
    pub(crate) body: Map<String, Value>,
    /// Metadata entries the answer holds.
    #[serde(default)]
    pub(crate) metadata: Map<String, Value>,
    /// Metadata entries it does not hold.
    #[serde(default)]
    pub(crate) absent_metadata: Vec<String>,
}

#[derive(Deserialize)]
struct File {
    scenarios: Vec<Scenario>,
}

/// Every scenario of the file.
pub(crate) static ALL: LazyLock<Vec<Scenario>> = LazyLock::new(|| {
    [SCENARIOS, GOFF_SCENARIOS]
        .into_iter()
        .flat_map(|text| serde_json::from_str::<File>(text).unwrap().scenarios)
        .collect()
});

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

    /// The scenarios of the feature.
    pub(crate) fn scenarios(self) -> impl Iterator<Item = &'static Scenario> {
        ALL.iter().filter(move |scenario| {
            self.prefixes()
                .iter()
                .any(|prefix| scenario.name.starts_with(prefix))
        })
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

/// The scenarios that no feature or more than one takes.
pub(crate) fn unsorted() -> Vec<&'static str> {
    ALL.iter()
        .filter(|scenario| {
            let takers = FEATURES
                .iter()
                .filter(|feature| feature.scenarios().any(|other| other.name == scenario.name));
            takers.count() != 1
        })
        .map(|scenario| scenario.name.as_str())
        .collect()
}

impl Scenario {
    /// The type the scenario is evaluated as: that of its value, or the one its flag key names.
    pub(crate) fn kind(&self) -> Type {
        if let Some(kind) = self.evaluate_as {
            return kind;
        }
        match self.body.get("value") {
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
            Type::Boolean => json!(self.body.get("value") != Some(&json!(true))),
            Type::String => json!("the-default"),
            Type::Integer => json!(-1),
            Type::Float => json!(-1.5),
            Type::Object => json!({"default": true}),
        }
    }

    fn text(&self, field: &str) -> String {
        let value = self.body.get(field).and_then(Value::as_str);
        value.unwrap_or_default().to_owned()
    }

    /// What the SDK shows of the relay's answer: an error gives the default with reason `ERROR`, an answer with no
    /// value (a disabled flag) the default with the reason of the answer.
    pub(crate) fn want(&self) -> Details {
        let error_code = self.text("errorCode");
        let reason = if error_code.is_empty() {
            self.text("reason")
        } else {
            "ERROR".to_owned()
        };
        Details {
            value: self
                .body
                .get("value")
                .cloned()
                .unwrap_or_else(|| self.default_value()),
            variant: self.text("variant"),
            reason,
            error_code,
            ..Details::default()
        }
    }
}
