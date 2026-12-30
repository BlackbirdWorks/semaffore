//! Where an SDK does not surface what the relay answers. Each rule is a behaviour of the SDK, not of the relay, and a
//! row fails when the SDK stops doing it.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde::Deserialize;

use crate::Kind;
use crate::driver::Details;
use crate::scenarios::Scenario;

/// The defects of official OFREP providers that semaphore's suites record.
const PROVIDER_ANSWERS: &str =
    include_str!("../../../../provider_tests/ofrep-scenarios/provider-answers.json");

#[derive(Deserialize)]
struct File {
    providers: BTreeMap<String, Provider>,
}

#[derive(Deserialize)]
struct Provider {
    answers: BTreeMap<String, Answer>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    error_code: String,
    reason: String,
}

static ANSWERS: LazyLock<File> = LazyLock::new(|| serde_json::from_str(PROVIDER_ANSWERS).unwrap());

/// The Java OFREP provider, which the remote GO Feature Flag provider for Java resolves with.
fn java(scenario: &Scenario, want: &mut Details) {
    // the file names the one disabled scenario of semaphore; every disabled flag answers as it does
    let name = if want.reason == "DISABLED" {
        "disabled flag"
    } else {
        scenario.name.as_str()
    };
    if let Some(answer) = ANSWERS.providers["java"].answers.get(name) {
        want.error_code.clone_from(&answer.error_code);
        want.reason.clone_from(&answer.reason);
        "".clone_into(&mut want.variant);
    }
}

/// A GO Feature Flag provider that evaluates in process names the default rule of a flag with targeting `DEFAULT`, and
/// a rule that splits `TARGETING_MATCH_SPLIT`.
fn in_process(scenario: &Scenario, want: &mut Details) {
    let default_rule = scenario.name.contains("miss") || scenario.name.ends_with("the attribute");
    if default_rule && want.reason == "TARGETING_MATCH" {
        "DEFAULT".clone_into(&mut want.reason);
    }
    if scenario
        .name
        .starts_with("rule with a percentage, rule matches")
    {
        "TARGETING_MATCH_SPLIT".clone_into(&mut want.reason);
    }
}

/// The .NET contrib provider refuses a context without a targeting key itself, and drops the variant of a disabled
/// flag.
fn dotnet_contrib(scenario: &Scenario, want: &mut Details) {
    if want.reason == "DISABLED" {
        want.variant.clear();
        return;
    }
    let code = match scenario.name.as_str() {
        "rollout with an empty targeting key" => "GENERAL",
        "static flag with an empty context"
        | "rollout without a targeting key"
        | "rollout with a targeting key that is a number" => "INVALID_CONTEXT",
        _ => return,
    };
    want.value = scenario.default_value();
    want.variant.clear();
    "ERROR".clone_into(&mut want.reason);
    code.clone_into(&mut want.error_code);
}

/// Whether the SDK shows a metadata entry that the relay leaves out of its answer: a provider that evaluates in process
/// has the flag file. The Java one shows an object or a list as text and drops a null.
pub(crate) fn keeps(kind: Kind, key: &str) -> bool {
    kind.in_process() && !(kind == Kind::JavaInProcess && key == "none")
}

/// Whether the SDK shows the metadata of this answer: the .NET contrib provider has none for a disabled flag.
pub(crate) fn shows_metadata(kind: Kind, scenario: &Scenario) -> bool {
    !(kind == Kind::DotnetContrib && scenario.want().reason == "DISABLED")
}

/// What the SDK of `kind` shows of the scenario.
pub(crate) fn want(kind: Kind, scenario: &Scenario) -> Details {
    let mut want = scenario.want();
    match kind {
        Kind::JavaOfrep | Kind::JavaGoff => java(scenario, &mut want),
        Kind::JsInProcess | Kind::GoInProcess | Kind::JavaInProcess | Kind::DotnetInProcess => {
            in_process(scenario, &mut want);
        }
        Kind::DotnetContrib => dotnet_contrib(scenario, &mut want),
        Kind::JsWeb
        | Kind::JsServer
        | Kind::JsGoff
        | Kind::GoOfrep
        | Kind::GoGoff
        | Kind::PythonOfrep
        | Kind::DotnetOfrep
        | Kind::DotnetGoff => {}
    }
    want
}
