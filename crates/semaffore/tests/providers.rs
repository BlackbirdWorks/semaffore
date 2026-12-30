//! Every provider client against this relay: one table of client by feature. The drivers of
//! BlackbirdWorks/ofrep-providers hold the SDKs; this test starts them all, writes the flag data and says what each
//! SDK must answer. Feature `emulator`; needs Docker.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "providers/deviations.rs"]
mod deviations;
#[path = "providers/driver.rs"]
mod driver;
#[path = "common/relay_process.rs"]
mod relay_process;
#[path = "providers/scenarios.rs"]
mod scenarios;
#[path = "providers/stack.rs"]
mod stack;

use std::sync::Arc;
use std::time::Duration;

use driver::{Client, Create, Details, Evaluate, Options, Type};
use rstest::rstest;
use scenarios::{Feature, Scenario};
use semaffore_testhelpers::{test_timeout, wait_until};
use serde_json::{Value, json};
use stack::{FlagSet, Stack, stack};

const TICK: Duration = Duration::from_millis(100);
/// How often an SDK that polls asks for the flags.
const POLL_MS: u32 = 500;
/// How long one request for events waits in the driver.
const EVENT_WAIT_MS: u32 = 10_000;

/// A provider of a driver image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    JsWeb,
    JsServer,
    JsGoff,
    JsInProcess,
    GoOfrep,
    GoGoff,
    GoInProcess,
    PythonOfrep,
    JavaOfrep,
    JavaGoff,
    JavaInProcess,
    DotnetOfrep,
    DotnetGoff,
    DotnetInProcess,
    DotnetContrib,
}

impl Kind {
    /// The image and the kind name of the driver contract.
    const fn driver(self) -> (&'static str, &'static str) {
        match self {
            Self::JsWeb => ("js", "ofrep-web"),
            Self::JsServer => ("js", "ofrep-server"),
            Self::JsGoff => ("js", "goff"),
            Self::JsInProcess => ("js", "goff-inprocess"),
            Self::GoOfrep => ("go", "ofrep"),
            Self::GoGoff => ("go", "goff"),
            Self::GoInProcess => ("go", "goff-inprocess"),
            Self::PythonOfrep => ("python", "ofrep"),
            Self::JavaOfrep => ("java", "ofrep"),
            Self::JavaGoff => ("java", "goff"),
            Self::JavaInProcess => ("java", "goff-inprocess"),
            Self::DotnetOfrep => ("dotnet", "ofrep"),
            Self::DotnetGoff => ("dotnet", "goff"),
            Self::DotnetInProcess => ("dotnet", "goff-inprocess"),
            Self::DotnetContrib => ("dotnet", "goff-contrib"),
        }
    }

    const fn in_process(self) -> bool {
        matches!(
            self,
            Self::JsInProcess | Self::GoInProcess | Self::JavaInProcess | Self::DotnetInProcess
        )
    }

    /// Whether the SDK reads the flags on an interval of its own.
    const fn polls(self) -> bool {
        matches!(self, Self::JsWeb) || self.in_process()
    }

    /// The options of a row that evaluates and nothing else.
    fn options(self) -> Options {
        let data_collector = matches!(
            self,
            Self::JsGoff
                | Self::JsInProcess
                | Self::GoGoff
                | Self::GoInProcess
                | Self::JavaGoff
                | Self::JavaInProcess
                | Self::DotnetGoff
                | Self::DotnetInProcess
        );
        Options {
            cache: matches!(self, Self::JsWeb | Self::GoGoff).then_some("disabled"),
            disable_data_collection: data_collector.then_some(true),
            poll_interval_ms: None,
        }
    }
}

/// A row: its own flag set, and one SDK instance on it.
struct Row {
    stack: Arc<Stack>,
    set: FlagSet,
    client: Client,
    kind: Kind,
}

impl Row {
    /// A row whose flag set holds `flags`, with no instance created yet.
    async fn start(kind: Kind, feature: &str, flags: &str) -> Self {
        Self::with_segments(kind, feature, flags, None).await
    }

    /// The same, with segments in the flag set.
    async fn with_segments(kind: Kind, feature: &str, flags: &str, segments: Option<&str>) -> Self {
        let stack = stack();
        let (image, name) = kind.driver();
        let id = format!("{image}-{name}-{feature}").to_lowercase();
        let driver = stack.driver(image).await;
        let set = stack.flag_set(&id, flags, segments).await;
        Self {
            client: Client::new(&driver, &id),
            stack,
            set,
            kind,
        }
    }

    /// The request that creates the instance of the row, with the static context a web SDK has.
    fn instance(&self, context: &Value) -> Create {
        Create {
            kind: self.kind.driver().1,
            relay_url: self.stack.relay_url(),
            api_key: self.set.api_key.clone(),
            context: (self.kind == Kind::JsWeb).then(|| context.clone()),
            options: self.kind.options(),
        }
    }

    /// What the SDK answers for the scenario.
    async fn answer(&self, scenario: &Scenario) -> Details {
        let web = self.kind == Kind::JsWeb;
        if web {
            self.client.set_context(&scenario.context).await;
        }
        self.client
            .evaluate(&Evaluate {
                flag_key: &scenario.flag,
                kind: scenario.kind(),
                default: scenario.default_value(),
                context: (!web).then_some(&scenario.context),
            })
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

/// The context of the rows that do not come from a scenario.
fn user() -> Value {
    json!({"targetingKey": "user-1", "plan": "free"})
}

/// A flag whose value the plan of the context picks, and by default is `hello`.
fn greeting(default: &str) -> String {
    format!(
        "greeting:\n  variations: {{hello: hello, bye: bye, pro: pro}}\n  targeting:\n    \
         - {{name: pro-users, query: plan eq \"pro\", variation: pro}}\n  \
         defaultRule: {{variation: {default}}}\n"
    )
}

impl Row {
    /// The value of `greeting` as the SDK answers it now.
    async fn greeting(&self, context: &Value) -> Value {
        let got = self
            .client
            .evaluate(&Evaluate {
                flag_key: "greeting",
                kind: Type::String,
                default: json!("the-default"),
                context: (self.kind != Kind::JsWeb).then_some(context),
            })
            .await;
        got.value
    }

    /// Wait until the same instance answers `want`.
    async fn until_greeting(&self, want: &str) {
        let context = user();
        let seen = wait_until(TICK, async || self.greeting(&context).await == want).await;
        assert!(seen, "greeting never became {want}");
    }

    /// Create the instance of a row that follows the changes of its flags.
    async fn follow(&self) {
        let mut create = self.instance(&user());
        create.options.poll_interval_ms = self.kind.polls().then_some(POLL_MS);
        self.client.create(&create).await.unwrap();
    }
}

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
    let row = Row::start(kind, "type-mismatch", &greeting("hello")).await;
    row.follow().await;
    let context = user();
    let got = row
        .client
        .evaluate(&Evaluate {
            flag_key: "greeting",
            kind: Type::Boolean,
            default: json!(true),
            context: (kind != Kind::JsWeb).then_some(&context),
        })
        .await;
    row.client.close().await;
    // the .NET OFREP provider, which the .NET GO Feature Flag provider resolves with, calls it a parse error
    let code = match kind {
        Kind::DotnetOfrep | Kind::DotnetGoff => "PARSE_ERROR",
        _ => "TYPE_MISMATCH",
    };
    assert_eq!(
        (got.value, got.reason.as_str(), got.error_code.as_str()),
        (json!(true), "ERROR", code)
    );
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
    row.stack.write_flags(&row.set.name, &greeting("bye"));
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
    let mut after = row.client.events(0, 0).await.last;
    row.stack.write_flags(&row.set.name, &greeting("bye"));
    let changed = tokio::time::timeout(test_timeout(), async {
        loop {
            let next = row.client.events(after, EVENT_WAIT_MS).await;
            after = next.last;
            let change = next
                .events
                .into_iter()
                .find(|event| event.kind == "configurationChanged");
            if let Some(change) = change {
                break change.flags_changed;
            }
        }
    })
    .await
    .expect("no configurationChanged event");
    row.until_greeting("bye").await;
    row.client.close().await;
    assert!(
        changed.is_empty() || changed == ["greeting"],
        "flags changed: {changed:?}"
    );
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

/// The flags and the segments of the segment rows: `beta` is on for the members of `testers`, who are `alice`.
const SEGMENT_FLAGS: &str = include_str!("../../../provider_tests/segments/flags.yaml");
const SEGMENTS: &str = include_str!("../../../provider_tests/segments/segments.yaml");

impl Row {
    /// The value and the variant of `beta` for `targeting_key`.
    async fn beta(&self, targeting_key: &str) -> (Value, String) {
        let context = json!({"targetingKey": targeting_key});
        let web = self.kind == Kind::JsWeb;
        if web {
            self.client.set_context(&context).await;
        }
        let got = self
            .client
            .evaluate(&Evaluate {
                flag_key: "beta",
                kind: Type::Boolean,
                default: json!(false),
                context: (!web).then_some(&context),
            })
            .await;
        (got.value, got.variant)
    }
}

#[rstest]
#[tokio::test]
async fn segment_members_and_a_change_of_them(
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
    let row = Row::with_segments(kind, "segments", SEGMENT_FLAGS, Some(SEGMENTS)).await;
    row.follow().await;
    let on = (json!(true), "on".to_owned());
    let off = (json!(false), "off".to_owned());
    assert_eq!(row.beta("alice").await, on);
    assert_eq!(row.beta("bob").await, off);
    assert_eq!(SEGMENTS.matches("[alice]").count(), 1, "segments.yaml");
    row.stack
        .write_segments(&row.set.name, &SEGMENTS.replace("[alice]", "[alice, bob]"));
    let seen = wait_until(TICK, async || row.beta("bob").await == on).await;
    assert!(seen, "bob never became a member");
    row.client.close().await;
}

/// The key a row sends instead of its own.
#[derive(Clone, Copy, Debug)]
enum BadKey {
    Unknown,
    Empty,
}

/// How the SDK shows a refused key: at the start when its provider calls the relay then, else on the first evaluation.
const fn refusal_of(kind: Kind) -> &'static str {
    match kind {
        Kind::JsWeb | Kind::JsInProcess | Kind::JavaInProcess => "start PROVIDER_FATAL",
        Kind::GoInProcess | Kind::DotnetInProcess => "start GENERAL",
        Kind::DotnetOfrep | Kind::DotnetGoff => "evaluation PROVIDER_NOT_READY",
        Kind::JsServer
        | Kind::JsGoff
        | Kind::GoOfrep
        | Kind::GoGoff
        | Kind::PythonOfrep
        | Kind::JavaOfrep
        | Kind::JavaGoff
        | Kind::DotnetContrib => "evaluation GENERAL",
    }
}

#[rstest]
#[tokio::test]
async fn refused_key(
    #[values(BadKey::Unknown, BadKey::Empty)] key: BadKey,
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
        BadKey::Unknown => format!("not-{}", row.set.api_key),
        BadKey::Empty => String::new(),
    };
    let refusal = row.client.create(&create).await;
    let got = if let Err(error) = refusal {
        format!("start {}", error.code)
    } else {
        let context = user();
        let details = row
            .client
            .evaluate(&Evaluate {
                flag_key: "greeting",
                kind: Type::String,
                default: json!("the-default"),
                context: (kind != Kind::JsWeb).then_some(&context),
            })
            .await;
        assert_eq!(details.value, "the-default");
        row.client.close().await;
        format!("evaluation {}", details.error_code)
    };
    assert_eq!(got, refusal_of(kind));
}

#[test]
fn every_scenario_is_in_one_feature() {
    assert_eq!(scenarios::unsorted(), Vec::<&str>::new());
}
