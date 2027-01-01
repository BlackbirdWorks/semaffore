//! The sequences of `ofrep-scenarios/sequences.json`, run through an SDK: what a step expects of the flags is asked of
//! one instance per key and context, and `publish` changes the flag files. What an SDK cannot show (the fields of
//! [`Expect`] named `_`) is left to `provider_scenarios.rs`, which sends the requests itself.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::{Map, Value};

use crate::driver::Type;

const SEQUENCES: &str = include_str!("../../../../provider_tests/ofrep-scenarios/sequences.json");

/// A sequence that a provider client runs.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Name {
    TagTwice,
    ValueChanged,
    UnaffectedContext,
    OutsideFlagList,
    OtherSet,
    TagOfAnotherContext,
    DisabledAndRemoved,
    Isolation,
    MadeUpIdentity,
    StreamLoop,
    Metadata,
    KeylessLoop,
}

/// Every one of [`Name`].
const RUN: [Name; 12] = [
    Name::TagTwice,
    Name::ValueChanged,
    Name::UnaffectedContext,
    Name::OutsideFlagList,
    Name::OtherSet,
    Name::TagOfAnotherContext,
    Name::DisabledAndRemoved,
    Name::Isolation,
    Name::MadeUpIdentity,
    Name::StreamLoop,
    Name::Metadata,
    Name::KeylessLoop,
];

/// The sequences that need a second relay held back behind a proxy, which sends the stream to one relay and the bulk
/// requests to the other; a driver takes one relay URL. `provider_scenarios.rs` runs their requests.
const NOT_RUN: [&str; 2] = [
    "a replica that is behind answers a change-triggered refetch from the new configuration",
    "a replica that is behind, notified with the date only",
];

impl Name {
    const fn text(self) -> &'static str {
        match self {
            Self::TagTwice => "bulk ETag: the same context twice, and If-None-Match",
            Self::ValueChanged => "bulk ETag: a flag value changed and published",
            Self::UnaffectedContext => {
                "bulk ETag: a change that cannot affect the result of this context keeps the tag"
            }
            Self::OutsideFlagList => {
                "bulk ETag: a change outside the requested flag list keeps the tag"
            }
            Self::OtherSet => {
                "bulk ETag: another flag set changing, and a reload with no change for this one"
            }
            Self::TagOfAnotherContext => {
                "bulk ETag: a tag of one context never validates another context whose result differs"
            }
            Self::DisabledAndRemoved => "bulk ETag: a disabled flag, and a removed flag",
            Self::Isolation => "flag sets are isolated, single and bulk",
            Self::MadeUpIdentity => {
                "a made up configuration identity is answered with what the relay has"
            }
            Self::StreamLoop => "the event stream loop: connect, change, notification, refetch",
            Self::Metadata => "response level and flag metadata",
            Self::KeylessLoop => "a keyless flag set follows the same loop",
        }
    }

    /// The sequence and its shared documents and contexts.
    pub(crate) fn load(self) -> (Sequence, Assets) {
        let file = file();
        let sequence = file
            .sequences
            .into_iter()
            .find(|sequence| sequence.name == self.text())
            .unwrap_or_else(|| panic!("no sequence {:?}", self.text()));
        let assets = Assets {
            documents: file.documents,
            contexts: file.contexts,
        };
        (sequence, assets)
    }
}

/// The sequences of the file that neither run nor are listed as not run.
pub(crate) fn unsorted() -> Vec<String> {
    file()
        .sequences
        .into_iter()
        .map(|sequence| sequence.name)
        .filter(|name| {
            !NOT_RUN.contains(&name.as_str()) && !RUN.iter().any(|run| run.text() == *name)
        })
        .collect()
}

/// Documents and evaluation contexts referenced by the steps of a sequence.
pub(crate) struct Assets {
    documents: BTreeMap<String, String>,
    contexts: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct File {
    documents: BTreeMap<String, String>,
    contexts: BTreeMap<String, Value>,
    sequences: Vec<Sequence>,
}

fn file() -> File {
    serde_json::from_str(SEQUENCES).unwrap()
}

#[derive(Deserialize)]
pub(crate) struct Sequence {
    name: String,
    #[serde(default)]
    relays: BTreeMap<String, Relay>,
    /// The flag sets of the first generation.
    pub(crate) store: Vec<FlagSet>,
    pub(crate) steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Relay {
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    admin_keys: Vec<String>,
}

impl Sequence {
    /// Whether a relay of the sequence serves the change stream.
    pub(crate) fn stream(&self) -> bool {
        self.relays.values().any(|relay| relay.stream)
    }

    /// The admin keys of its relays.
    pub(crate) fn admin_keys(&self) -> Vec<String> {
        self.relays
            .values()
            .flat_map(|relay| relay.admin_keys.clone())
            .collect()
    }

    /// Whether a step of it expects a refusal of the key.
    pub(crate) fn refuses(&self) -> bool {
        self.steps.iter().any(|step| {
            matches!(step, Step::Request(request) if matches!(request.expect.status, 401 | 403))
        })
    }

    /// Whether it needs a relay of its own: a public flag set, or a setting of the relay.
    pub(crate) fn own_relay(&self) -> bool {
        self.stream()
            || !self.admin_keys().is_empty()
            || self.store.iter().any(|set| set.keys.is_empty())
    }
}

#[derive(Deserialize)]
pub(crate) struct FlagSet {
    pub(crate) name: String,
    document: String,
    pub(crate) keys: Vec<String>,
}

impl FlagSet {
    /// The flag file of the set.
    pub(crate) fn flags<'a>(&self, assets: &'a Assets) -> &'a str {
        &assets.documents[&self.document]
    }

    /// The type of the variations of `flag`; text for a flag that is not there.
    pub(crate) fn kind(&self, assets: &Assets, flag: &str) -> Type {
        let flags: Value = semaffore_config::yaml::from_str(self.flags(assets)).unwrap();
        let variations = flags[flag]["variations"].as_object();
        let first = variations.and_then(|map| map.values().next());
        first.map_or(Type::String, type_of)
    }
}

/// The type an SDK reads this value as.
pub(crate) fn type_of(value: &Value) -> Type {
    match value {
        Value::Bool(_) => Type::Boolean,
        Value::Number(number) if number.is_i64() => Type::Integer,
        Value::Number(_) => Type::Float,
        Value::String(_) => Type::String,
        Value::Null | Value::Array(_) | Value::Object(_) => Type::Object,
    }
}

#[derive(Deserialize)]
#[serde(tag = "do", rename_all = "camelCase")]
pub(crate) enum Step {
    Request(Request),
    Publish { store: Vec<FlagSet> },
    Connect {},
    Event {},
}

#[derive(Deserialize)]
pub(crate) struct Request {
    pub(crate) key: String,
    context: String,
    pub(crate) single: Option<String>,
    pub(crate) expect: Expect,
}

impl Request {
    /// Its evaluation context.
    pub(crate) fn context<'a>(&self, assets: &'a Assets) -> &'a Value {
        &assets.contexts[&self.context]
    }
}

/// What a step expects of the flags.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Expect {
    pub(crate) status: u16,
    pub(crate) values: Map<String, Value>,
    pub(crate) reasons: BTreeMap<String, String>,
    pub(crate) no_value: Vec<String>,
    pub(crate) absent: Vec<String>,
    pub(crate) flag_metadata: BTreeMap<String, Map<String, Value>>,
    pub(crate) error_code: Option<String>,
    /// The tag of the answer: a driver shows none.
    #[serde(rename = "etag")]
    _etag: IgnoredAny,
    /// A 304 has no body: the SDK answers from what it holds.
    #[serde(rename = "emptyBody")]
    _empty_body: IgnoredAny,
    /// The stream fields of the answer.
    #[serde(rename = "eventStreams")]
    _event_streams: IgnoredAny,
    /// The metadata of the answer as a whole, not of a flag.
    #[serde(rename = "metadata")]
    _metadata: IgnoredAny,
}
