//! Every provider client against this relay: one table of client by feature. The drivers of
//! BlackbirdWorks/ofrep-providers hold the SDKs; this test starts them all, writes the flag data and says what each
//! SDK must answer. The relay reads the flag sets from the S3 emulator and the segments from Valkey. Feature
//! `emulator`; needs Docker and the Go toolchain (`tools/sdkwriter` writes the segment members).
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "providers/deviations.rs"]
mod deviations;
#[path = "providers/driver.rs"]
mod driver;
#[path = "common/relay_process.rs"]
mod relay_process;
#[path = "providers/row.rs"]
mod row;
#[path = "providers/scenarios.rs"]
mod scenarios;
#[path = "common/sdkwriter.rs"]
pub mod sdkwriter;
#[path = "providers/sequences.rs"]
mod sequences;
#[path = "providers/stack.rs"]
mod stack;
#[path = "common/valkey_docker.rs"]
pub mod valkey_docker;
#[path = "providers/versions.rs"]
mod versions;

use std::collections::BTreeMap;
use std::time::Duration;

use driver::{Details, Type};
use relay_process::http_client;
use row::{Kind, Row, greeting, refusal_of, user};
use rstest::rstest;
use scenarios::{Feature, Scenario};
use semaffore_testhelpers::wait_until;
use sequences::{Name, Request, Sequence, Step, type_of};
use serde_json::{Value, json};
use stack::{RelaySetup, SetFiles, stack};

const TICK: Duration = Duration::from_millis(100);
/// How often an SDK that polls asks for the flags.
const POLL_MS: u32 = 500;
/// How long one request for events waits in the driver.
const EVENT_WAIT_MS: u32 = 10_000;

impl Row {
    /// What the SDK answers for the scenario.
    async fn answer(&self, scenario: &Scenario) -> Details {
        if self.kind == Kind::JsWeb {
            self.client.set_context(&scenario.context).await;
        }
        self.details(
            &scenario.flag,
            scenario.kind(),
            scenario.default_value(),
            &scenario.context,
        )
        .await
    }
}

/// Where the answer differs from what the scenario expects.
fn difference(kind: Kind, scenario: &Scenario, got: &Details) -> Option<String> {
    let want = deviations::want(kind, scenario);
    let answer = |details: &Details| {
        (
            details.value.clone(),
            details.variant.clone(),
            details.reason.clone(),
            details.error_code.clone(),
        )
    };
    let shown = deviations::shows_metadata(kind, scenario);
    let metadata_held = scenario
        .metadata
        .iter()
        .all(|(key, value)| got.flag_metadata.get(key) == shown.then_some(value));
    let metadata_absent = scenario.metadata.is_empty()
        || scenario
            .absent_metadata
            .iter()
            .all(|key| got.flag_metadata.contains_key(key) == deviations::keeps(kind, key));
    (answer(&want) != answer(got) || !metadata_held || !metadata_absent)
        .then(|| format!("{}: want {:?}, got {got:?}", scenario.name, answer(&want)))
}

#[rstest]
#[case::statics(Feature::Static)]
#[case::targeting(Feature::Targeting)]
#[case::rollout(Feature::Rollout)]
#[case::targeting_key_missing(Feature::TargetingKeyMissing)]
#[case::scheduled(Feature::Scheduled)]
#[case::disabled(Feature::Disabled)]
#[case::metadata(Feature::Metadata)]
#[case::flag_not_found(Feature::FlagNotFound)]
#[case::goff_types(Feature::GoffTypes)]
#[case::goff_disabled(Feature::GoffDisabled)]
#[case::goff_rules(Feature::GoffRules)]
#[tokio::test]
async fn evaluation(
    #[case] feature: Feature,
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    scenario_row(kind, feature).await;
}

/// No Java rows: the Java driver sends a targeting key that is a number as text.
#[rstest]
#[tokio::test]
async fn targeting_key_that_is_a_number(
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    scenario_row(kind, Feature::TargetingKeyNumber).await;
}

/// Every scenario of the feature, asked of one instance.
async fn scenario_row(kind: Kind, feature: Feature) {
    let row = Row::start(kind, &format!("{feature:?}"), feature.flags()).await;
    let first = feature.scenarios().next().unwrap();
    row.client
        .create(&row.instance(&first.context))
        .await
        .unwrap();
    let mut wrong = Vec::new();
    for scenario in feature.scenarios() {
        let got = row.answer(scenario).await;
        wrong.extend(difference(kind, scenario, &got));
    }
    row.client.close().await;
    assert_eq!(wrong, Vec::<String>::new());
}

/// The flags of every type, and the types each is asked as though it were.
const TYPED_FLAGS: &str = "boolean:\n  variations: {a: true}\n  defaultRule: {variation: a}\n\
    string:\n  variations: {a: word}\n  defaultRule: {variation: a}\n\
    integer:\n  variations: {a: 100}\n  defaultRule: {variation: a}\n\
    float:\n  variations: {a: 100.25}\n  defaultRule: {variation: a}\n\
    object:\n  variations: {a: {k: v}}\n  defaultRule: {variation: a}\n";

const TYPES: [(&str, Type); 5] = [
    ("boolean", Type::Boolean),
    ("string", Type::String),
    ("integer", Type::Integer),
    ("float", Type::Float),
    ("object", Type::Object),
];

fn default_of(kind: Type) -> Value {
    match kind {
        Type::Boolean => json!(false),
        Type::String => json!("the-default"),
        Type::Integer => json!(-1),
        Type::Float => json!(-1.5),
        Type::Object => json!({"default": true}),
    }
}

/// Every flag type asked as every other type.
#[rstest]
#[tokio::test]
async fn type_mismatch(
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    let row = Row::start(kind, "type-mismatch", TYPED_FLAGS).await;
    row.follow().await;
    let context = user();
    let mut wrong = Vec::new();
    for (flag, _) in TYPES {
        for (asked_name, asked) in TYPES.into_iter().filter(|(name, _)| *name != flag) {
            let default = default_of(asked);
            let got = row.details(flag, asked, default.clone(), &context).await;
            let want = deviations::mismatch(kind, flag, asked_name, default);
            let got = (got.value, got.reason, got.error_code);
            if got != want {
                wrong.push(format!(
                    "{flag} as {asked_name}: want {want:?}, got {got:?}"
                ));
            }
        }
    }
    row.client.close().await;
    assert_eq!(wrong, Vec::<String>::new());
}

#[rstest]
#[tokio::test]
async fn flag_change_reaches_the_same_instance(
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    let row = Row::start(kind, "flag-change", &greeting("hello")).await;
    row.follow().await;
    row.until_greeting("hello").await;
    row.write_flags(&greeting("bye")).await;
    row.until_greeting("bye").await;
    row.client.close().await;
}

#[rstest]
#[tokio::test]
async fn relay_stopped_and_started(
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    let mut row = Row::alone(kind, "restart", &greeting("hello"), RelaySetup::default()).await;
    row.follow().await;
    row.until_greeting("hello").await;
    row.restart_relay(&greeting("bye")).await;
    row.until_greeting("bye").await;
    row.client.close().await;
}

/// The kinds that poll with a validator: an unchanged answer is a 304, and the change after it is taken.
#[rstest]
#[tokio::test]
async fn not_modified_and_then_new(
    #[values(
        Kind::JsWeb,
        Kind::JsInProcess,
        Kind::GoInProcess,
        Kind::JavaInProcess,
        Kind::DotnetInProcess
    )]
    kind: Kind,
) {
    let setup = RelaySetup {
        debug: true,
        ..RelaySetup::default()
    };
    let row = Row::alone(kind, "not-modified", &greeting("hello"), setup).await;
    row.follow().await;
    row.until_greeting("hello").await;
    let polled = wait_until(TICK, async || {
        row.relay().log_of().contains(r#""status":304"#)
    })
    .await;
    assert!(polled, "no 304: {}", row.relay().log_of());
    row.write_flags(&greeting("bye")).await;
    row.until_greeting("bye").await;
    row.client.close().await;
}

/// The kinds that report a change of the flags as an event.
#[rstest]
#[tokio::test]
async fn change_event(
    #[values(
        Kind::JsWeb,
        Kind::JsInProcess,
        Kind::GoInProcess,
        Kind::JavaInProcess,
        Kind::DotnetInProcess
    )]
    kind: Kind,
) {
    let row = Row::start(kind, "change-event", &greeting("hello")).await;
    row.follow().await;
    row.until_greeting("hello").await;
    let after = row.client.events(0, 0).await.last;
    row.write_flags(&greeting("bye")).await;
    let changed = row.changed_after(after).await;
    row.until_greeting("bye").await;
    row.client.close().await;
    assert!(
        changed.is_empty() || changed == ["greeting"],
        "flags changed: {changed:?}"
    );
}

/// Wait until the relay counts a subscriber of its stream: a change before that is not told to it.
async fn until_subscribed(row: &Row) {
    let http = http_client();
    let url = format!("http://127.0.0.1:{}/info", row.relay().ports.1);
    let subscribed = wait_until(TICK, async || {
        let body = http.get(&url).send().await.unwrap().text().await.unwrap();
        let info: Value = serde_json::from_str(&body).unwrap();
        info["streams"]["sse"]["registered"].as_u64() > Some(0)
    })
    .await;
    assert!(subscribed, "no subscriber: {}", row.relay().log_of());
}

/// The web SDK does not poll here, so the only way to the new value is the event of the stream.
#[rstest]
#[tokio::test]
async fn event_streams(#[values(Kind::JsWeb)] kind: Kind) {
    let setup = RelaySetup {
        stream: true,
        ..RelaySetup::default()
    };
    let row = Row::alone(kind, "event-streams", &greeting("hello"), setup).await;
    let mut create = row.instance(&user());
    create.options.stream = Some(true);
    create.options.poll_interval_ms = Some(0);
    row.client.create(&create).await.unwrap();
    row.until_greeting("hello").await;
    until_subscribed(&row).await;
    let after = row.client.events(0, 0).await.last;
    row.write_flags(&greeting("bye")).await;
    let changed = row.changed_after(after).await;
    row.until_greeting("bye").await;
    row.client.close().await;
    assert_eq!(changed, ["greeting"]);
}

#[rstest]
#[tokio::test]
async fn context_change_of_a_web_sdk(#[values(Kind::JsWeb)] kind: Kind) {
    let row = Row::start(kind, "context-change", &greeting("hello")).await;
    row.follow().await;
    let context = user();
    assert_eq!(row.greeting(&context).await, "hello");
    row.client
        .set_context(&json!({"targetingKey": "user-1", "plan": "pro"}))
        .await;
    assert_eq!(row.greeting(&context).await, "pro");
    row.client
        .set_context(&json!({"targetingKey": "user-2", "plan": "other"}))
        .await;
    assert_eq!(row.greeting(&context).await, "hello");
    row.client.close().await;
}

/// Where the members of the segment are.
#[derive(Clone, Copy, Debug)]
enum Members {
    /// In the segments file.
    File,
    /// In Valkey, held whole by the relay.
    Snapshot,
    /// In Valkey, asked for one id at a time.
    Lookup,
}

/// The flag and the segments of the segment rows: `beta` is on for the members of `testers`, who are `alice`.
const SEGMENT_FLAGS: &str = include_str!("../../../provider_tests/segments/flags.yaml");
const SEGMENTS: &str = include_str!("../../../provider_tests/segments/segments.yaml");

/// The segments file of a row, whose segment has the name of the row in Valkey.
fn segments_file(members: Members, name: &str) -> String {
    let mode = match members {
        Members::File => return SEGMENTS.to_owned(),
        Members::Snapshot => "snapshot",
        Members::Lookup => "lookup",
    };
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: {name}, connection: segments, mode: \
         {mode}}}\n"
    )
}

impl Row {
    /// The value and the variant of `beta` for `targeting_key`.
    async fn beta(&self, targeting_key: &str) -> (Value, String) {
        let context = json!({"targetingKey": targeting_key});
        if self.kind == Kind::JsWeb {
            self.client.set_context(&context).await;
        }
        let got = self
            .details("beta", Type::Boolean, json!(false), &context)
            .await;
        (got.value, got.variant)
    }

    /// Set the members of the segment of the row.
    async fn set_members(&self, members: Members, name: &str, ids: &[&str]) {
        let mode = match members {
            Members::File => {
                assert_eq!(SEGMENTS.matches("[alice]").count(), 1, "segments.yaml");
                let file = SEGMENTS.replace("[alice]", &format!("[{}]", ids.join(", ")));
                self.stack
                    .put(&format!("segments/{}.yaml", self.id), &file)
                    .await;
                return;
            }
            Members::Snapshot => "snapshot",
            Members::Lookup => "lookup",
        };
        self.stack
            .write_members(&json!({"op": "set", "segment": name, "mode": mode, "members": ids}));
    }
}

impl Row {
    /// Wait until `beta` for `targeting_key` is `want`.
    async fn until_beta(&self, targeting_key: &str, want: &(Value, String)) {
        let seen = wait_until(TICK, async || self.beta(targeting_key).await == *want).await;
        assert!(
            seen,
            "{targeting_key} never got {want:?}: {}",
            self.relay().log_of()
        );
    }

    /// A row with the segment flag, whose segment holds `alice`: the row and the name of its segment.
    async fn with_segment(kind: Kind, members: Members) -> (Self, String) {
        let row = Self::empty(kind, &format!("seg-{members:?}"), None).await;
        let name = if matches!(members, Members::File) {
            "testers".to_owned()
        } else {
            row.set_members(members, &row.id, &["alice"]).await;
            row.id.clone()
        };
        let flags = SEGMENT_FLAGS.replace("testers", &name);
        row.publish_set(&flags, Some(&segments_file(members, &name)))
            .await;
        (row, name)
    }
}

async fn segment_row(kind: Kind, members: Members) {
    let (row, name) = Row::with_segment(kind, members).await;
    row.follow().await;
    let on = (json!(true), "on".to_owned());
    let off = (json!(false), "off".to_owned());
    row.until_beta("alice", &on).await;
    assert_eq!(row.beta("bob").await, off);
    row.set_members(members, &name, &["alice", "bob"]).await;
    row.until_beta("bob", &on).await;
    row.set_members(members, &name, &["bob"]).await;
    row.until_beta("alice", &off).await;
    row.client.close().await;
}

#[rstest]
#[tokio::test]
async fn segment_members_and_a_change_of_them(
    #[values(Members::File, Members::Snapshot)] members: Members,
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    segment_row(kind, members).await;
}

/// The relay cannot put the members of a lookup segment into the flags, so no provider that evaluates in process is
/// here.
#[rstest]
#[tokio::test]
async fn segment_members_looked_up(
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    segment_row(kind, Members::Lookup).await;
}

/// One sequence through one SDK: the flag sets, and an instance for each key and context a step asks with.
struct Run {
    row: Row,
    sequence: &'static Sequence,
    /// The flag sets of the current generation.
    sets: &'static [sequences::FlagSet],
    instances: BTreeMap<(String, String), Row>,
}

impl Run {
    /// The name and the keys of a set: of the row's own when it shares the relay.
    fn named(&self, text: &str) -> String {
        if self.row.own.is_some() {
            text.to_owned()
        } else {
            format!("{}-{text}-{}", self.row.id, std::process::id())
        }
    }

    async fn publish(&mut self, sets: &'static [sequences::FlagSet]) {
        self.sets = sets;
        let prefix = if self.row.own.is_some() {
            format!("{}/", self.row.id)
        } else {
            String::new()
        };
        for set in sets {
            let keys: Vec<String> = set.keys.iter().map(|key| self.named(key)).collect();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let files = SetFiles {
                prefix: &prefix,
                name: &self.named(&set.name),
                keys: &keys,
                flags: set.flags(),
                segments: None,
            };
            self.row.stack.publish_set(self.row.relay(), &files).await;
        }
    }

    /// The set that a request with `key` reads.
    fn set_of(&self, key: &str) -> Option<&'static sequences::FlagSet> {
        self.sets.iter().find(|set| {
            if key.is_empty() {
                set.keys.is_empty()
            } else {
                set.keys.iter().any(|other| other == key)
            }
        })
    }

    /// The key a request sends: one of a set is the row's own.
    fn key(&self, key: &str) -> String {
        if key.is_empty() || self.sequence.admin_keys().iter().any(|admin| admin == key) {
            key.to_owned()
        } else {
            self.named(key)
        }
    }

    /// An instance with this key, not created yet, on the relay of the run.
    fn unmade(&self, number: usize, key: &str) -> Row {
        self.row.another(number, self.key(key))
    }

    /// A key the relay refuses: the start fails, or the first evaluation does.
    async fn refused(&self, request: &Request, number: usize) {
        let instance = self.unmade(number, &request.key);
        let mut create = instance.instance(request.context());
        create.relay_url = stack::url_of(self.row.relay());
        let got = if let Err(error) = instance.client.create(&create).await {
            format!("start {}", error.code)
        } else {
            let details = instance
                .details(
                    "shared",
                    Type::String,
                    json!("the-default"),
                    request.context(),
                )
                .await;
            assert_eq!(details.value, "the-default");
            instance.client.close().await;
            format!("evaluation {}", details.error_code)
        };
        assert_eq!(got, refusal_of(self.row.kind), "key {:?}", request.key);
    }

    async fn request(&mut self, request: &'static Request, number: usize) {
        if request.expect.status == 401 || request.expect.status == 403 {
            self.refused(request, number).await;
            return;
        }
        let context = request.context();
        let held = (request.key.clone(), context.to_string());
        if !self.instances.contains_key(&held) {
            let instance = self.unmade(number, &request.key);
            let mut create = instance.instance(context);
            create.relay_url = stack::url_of(self.row.relay());
            create.options.poll_interval_ms = self.row.kind.polls().then_some(POLL_MS);
            // the web SDK of a relay with a stream follows it, and does not poll
            if self.row.kind == Kind::JsWeb && self.sequence.stream() {
                create.options.stream = Some(true);
                create.options.poll_interval_ms = Some(0);
            }
            instance.client.create(&create).await.unwrap();
            if create.options.stream == Some(true) {
                until_subscribed(&self.row).await;
            }
            self.instances.insert(held.clone(), instance);
        }
        let asked = Asked {
            instance: &self.instances[&held],
            set: self.set_of(&request.key),
            request,
        };
        let holds = wait_until(TICK, async || asked.unmet().await.is_empty()).await;
        if !holds {
            assert_eq!(
                asked.unmet().await,
                Vec::<String>::new(),
                "step {number}: {}",
                self.row.relay().log_of()
            );
        }
    }
}

/// One instance asked what a step expects.
struct Asked<'a> {
    instance: &'a Row,
    set: Option<&'a sequences::FlagSet>,
    request: &'a Request,
}

impl Asked<'_> {
    async fn ask(&self, flag: &str, kind: Type) -> Details {
        let context = self.request.context();
        self.instance
            .details(flag, kind, default_of(kind), context)
            .await
    }

    /// The type the flag has in the set.
    fn kind_of(&self, flag: &str) -> Type {
        self.set.map_or(Type::String, |set| set.kind(flag))
    }

    async fn values(&self, unmet: &mut Vec<String>) {
        for (flag, value) in &self.request.expect.values {
            let got = self.ask(flag, type_of(value)).await;
            if got.value != *value || !got.error_code.is_empty() {
                unmet.push(format!("{flag}: want {value}, got {got:?}"));
            }
        }
    }

    async fn reasons(&self, unmet: &mut Vec<String>) {
        for (flag, reason) in &self.request.expect.reasons {
            let got = self.ask(flag, self.kind_of(flag)).await;
            let want = if reason == "DISABLED" {
                deviations::disabled(self.instance.kind)
            } else {
                (reason.clone(), String::new())
            };
            if (got.reason.clone(), got.error_code.clone()) != want {
                unmet.push(format!("{flag}: want {want:?}, got {got:?}"));
            }
        }
    }

    async fn no_values(&self, unmet: &mut Vec<String>) {
        for flag in &self.request.expect.no_value {
            let got = self.ask(flag, Type::String).await;
            if got.value != default_of(Type::String) {
                unmet.push(format!("{flag}: want the default, got {got:?}"));
            }
        }
    }

    /// The flags that must not be found: those a bulk answer leaves out, and that of a single request answered 404.
    fn gone(&self) -> Vec<&String> {
        let expect = &self.request.expect;
        // only the bulk request leaves out what `flagList` does not name
        let listed = self.request.context()["semaphore"]["flagList"].is_array()
            && self.instance.kind != Kind::JsWeb;
        let absent = expect.absent.iter().filter(|_| !listed);
        let missing = expect.error_code.as_ref().and(self.request.single.as_ref());
        absent.chain(missing).collect()
    }

    async fn not_found(&self, unmet: &mut Vec<String>) {
        for flag in self.gone() {
            let got = self.ask(flag, Type::String).await;
            if got.error_code != "FLAG_NOT_FOUND" {
                unmet.push(format!("{flag}: want FLAG_NOT_FOUND, got {got:?}"));
            }
        }
    }

    async fn metadata(&self, unmet: &mut Vec<String>) {
        for (flag, metadata) in &self.request.expect.flag_metadata {
            let got = self.ask(flag, self.kind_of(flag)).await;
            let held = metadata
                .iter()
                .all(|(key, value)| got.flag_metadata.get(key) == Some(value));
            if !held {
                unmet.push(format!("{flag}: want metadata {metadata:?}, got {got:?}"));
            }
        }
    }

    /// What the step expects of the flags and the instance does not answer.
    async fn unmet(&self) -> Vec<String> {
        let mut unmet = Vec::new();
        self.values(&mut unmet).await;
        self.reasons(&mut unmet).await;
        self.no_values(&mut unmet).await;
        self.not_found(&mut unmet).await;
        self.metadata(&mut unmet).await;
        unmet
    }
}

/// The sequences of `ofrep-scenarios/sequences.json`.
#[rstest]
#[case::tag_twice(Name::TagTwice)]
#[case::value_changed(Name::ValueChanged)]
#[case::unaffected_context(Name::UnaffectedContext)]
#[case::outside_flag_list(Name::OutsideFlagList)]
#[case::other_set(Name::OtherSet)]
#[case::tag_of_another_context(Name::TagOfAnotherContext)]
#[case::disabled_and_removed(Name::DisabledAndRemoved)]
#[case::isolation(Name::Isolation)]
#[case::made_up_identity(Name::MadeUpIdentity)]
#[case::stream_loop(Name::StreamLoop)]
#[case::metadata(Name::Metadata)]
#[case::keyless_loop(Name::KeylessLoop)]
#[tokio::test]
async fn sequence(
    #[case] name: Name,
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    let sequence = name.sequence();
    let feature = format!("{name:?}");
    let (image, driver_kind) = kind.driver();
    let own = sequence.own_relay().then(|| RelaySetup {
        prefix: format!("{image}-{driver_kind}-{feature}/").to_lowercase(),
        stream: sequence.stream(),
        debug: false,
        admin_keys: sequence.admin_keys(),
    });
    let mut run = Run {
        row: Row::empty(kind, &feature, own).await,
        sequence,
        sets: &[],
        instances: BTreeMap::new(),
    };
    run.publish(&sequence.store).await;
    for (number, step) in sequence.steps.iter().enumerate() {
        match step {
            Step::Request(request) => run.request(request, number).await,
            Step::Publish { store } => run.publish(store).await,
            // the SDK connects and takes the events itself
            Step::Connect {} | Step::Event {} => {}
        }
    }
    for instance in run.instances.into_values() {
        instance.client.close().await;
    }
}

/// The key a row sends instead of its own.
#[derive(Clone, Copy, Debug)]
enum BadKey {
    Unknown,
    Missing,
}

#[rstest]
#[tokio::test]
async fn refused_key(
    #[values(BadKey::Unknown, BadKey::Missing)] key: BadKey,
    #[values(
        Kind::JsWeb,
        Kind::JsServer,
        Kind::JsGoff,
        Kind::JsInProcess,
        Kind::GoOfrep,
        Kind::GoGoff,
        Kind::GoInProcess,
        Kind::PythonOfrep,
        Kind::JavaOfrep,
        Kind::JavaGoff,
        Kind::JavaInProcess,
        Kind::DotnetOfrep,
        Kind::DotnetGoff,
        Kind::DotnetInProcess,
        Kind::DotnetContrib
    )]
    kind: Kind,
) {
    let row = Row::start(kind, &format!("key-{key:?}"), &greeting("hello")).await;
    let mut create = row.instance(&user());
    create.api_key = match key {
        BadKey::Unknown => format!("not-{}", row.api_key),
        BadKey::Missing => String::new(),
    };
    let refusal = row.client.create(&create).await;
    let got = if let Err(error) = refusal {
        format!("start {}", error.code)
    } else {
        let details = row
            .details("greeting", Type::String, json!("the-default"), &user())
            .await;
        assert_eq!(details.value, "the-default");
        row.client.close().await;
        format!("evaluation {}", details.error_code)
    };
    assert_eq!(got, refusal_of(kind));
}

#[rstest]
#[case::dotnet("dotnet")]
#[case::go("go")]
#[case::java("java")]
#[case::js("js")]
#[case::python("python")]
#[tokio::test]
async fn sdk_versions(#[case] image: &str) {
    let url = format!("{}/v1/health", stack().driver(image).await);
    let response = http_client().get(url).send().await.unwrap();
    versions::check(image, &response.text().await.unwrap());
}

#[test]
fn every_scenario_is_in_one_feature() {
    assert_eq!(scenarios::unsorted(), Vec::<&str>::new());
}

#[test]
fn every_sequence_runs_or_is_listed() {
    assert_eq!(sequences::unsorted(), Vec::<&str>::new());
}
