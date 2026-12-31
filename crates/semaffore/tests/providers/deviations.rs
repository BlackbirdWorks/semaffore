//! Where an SDK does not surface what the relay answers. Each rule is a behaviour of the SDK, not of the relay, and a
//! row fails when the SDK stops doing it. Each names its source: a file of the old suites at tag `v0.1.0` of
//! ofrep-providers, or the SDK it was observed from, whose version `provider_tests/versions.json` pins.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Value, json};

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

/// Recorded provider answers parsed once per test.
pub(crate) struct Answers(File);

impl Answers {
    /// Parse `provider-answers.json` once.
    pub(crate) fn load() -> Self {
        Self(serde_json::from_str(PROVIDER_ANSWERS).unwrap())
    }
}

/// The Java OFREP provider, which the remote GO Feature Flag provider for Java resolves with.
///
/// Source: `ofrep-scenarios/provider-answers.json`, as recorded by semaphore's suites.
fn java(answers: &Answers, scenario: &Scenario, want: &mut Details) {
    // the file names the one disabled scenario of semaphore; every disabled flag answers as it does
    let name = if want.reason == "DISABLED" {
        "disabled flag"
    } else {
        scenario.name.as_str()
    };
    if let Some(answer) = answers.0.providers["java"].answers.get(name) {
        want.error_code.clone_from(&answer.error_code);
        want.reason.clone_from(&answer.reason);
        "".clone_into(&mut want.variant);
    }
}

/// A GO Feature Flag provider that evaluates in process names the default rule of a flag with targeting `DEFAULT`, and
/// a rule that splits `TARGETING_MATCH_SPLIT`.
///
/// Source: observed from the in process providers of the four SDKs, at the versions of `versions.json`.
fn in_process(scenario: &Scenario, want: &mut Details) {
    let default_rule = scenario.name.contains("miss")
        || scenario.name.ends_with("the attribute")
        || scenario.name.ends_with("below the boundary");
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

/// The rule evaluator of the Go provider in process matches no pre-release for `version ge 10.0.0-10`, so the default
/// rule answers both semver scenarios.
///
/// Source: `provider_tests/go/inprocess_test.go` (`otherAnswers`) of semaphore's port of the suite, the same provider
/// version as `versions.json` pins.
fn go_semver(scenario: &Scenario, want: &mut Details) {
    if scenario.name.starts_with("goff rules semver") {
        want.value = json!(false);
        "False".clone_into(&mut want.variant);
        "DEFAULT".clone_into(&mut want.reason);
    }
}

/// The .NET contrib provider refuses a context without a targeting key itself, and drops the variant of a disabled
/// flag.
///
/// Source: observed from `OpenFeature.Contrib.GOFeatureFlag`, at the version of `versions.json`.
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
/// has the flag file, so it shows what the file holds, never a `semaphore_` key, which the relay alone adds. The Java
/// one shows an object or a list as text and drops a null.
///
/// Source: observed from the in process providers, at the versions of `versions.json`.
pub(crate) fn keeps(kind: Kind, key: &str) -> bool {
    let in_file = !key.starts_with("semaphore_");
    kind.in_process() && in_file && !(kind == Kind::JavaInProcess && key == "none")
}

/// Whether the SDK shows the metadata of this answer: the .NET contrib provider has none for a disabled flag.
///
/// Source: observed from `OpenFeature.Contrib.GOFeatureFlag`, at the version of `versions.json`.
pub(crate) fn shows_metadata(kind: Kind, scenario: &Scenario) -> bool {
    !(kind == Kind::DotnetContrib && scenario.want().reason == "DISABLED")
}

/// What the SDK of `kind` shows of the scenario.
pub(crate) fn want(answers: &Answers, kind: Kind, scenario: &Scenario) -> Details {
    let mut want = scenario.want();
    match kind {
        Kind::JavaOfrep | Kind::JavaGoff => java(answers, scenario, &mut want),
        Kind::GoInProcess => {
            in_process(scenario, &mut want);
            go_semver(scenario, &mut want);
        }
        Kind::JsInProcess | Kind::JavaInProcess | Kind::DotnetInProcess => {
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

/// What the SDK of `kind` shows as the reason and error code of a disabled flag. The Java OFREP provider's answer is
/// that of `ofrep-scenarios/provider-answers.json` (semaphore's suites).
pub(crate) fn disabled(answers: &Answers, kind: Kind) -> (String, String) {
    match kind {
        Kind::JavaOfrep | Kind::JavaGoff => {
            let answer = &answers.0.providers["java"].answers["disabled flag"];
            (answer.reason.clone(), answer.error_code.clone())
        }
        _ => ("DISABLED".to_owned(), String::new()),
    }
}

/// Whether the SDK hands a value of the type of `flag` to a caller that asked for `asked`, and the value it hands
/// over. Observed from the SDKs, at the versions of `provider_tests/versions.json`; the relay answers every flag with
/// its own type, and the SDK does the check.
fn handed_over(kind: Kind, flag: &str, asked: &str) -> Option<Value> {
    use Kind::{
        DotnetInProcess, GoInProcess, JavaGoff, JavaInProcess, JavaOfrep, JsGoff, JsInProcess,
        JsServer, JsWeb, PythonOfrep,
    };
    let javascript = matches!(kind, JsWeb | JsServer | JsGoff | JsInProcess);
    // any value is an object to the Go, Java and .NET providers, but for the .NET one that evaluates in process
    let takes_any_object = !javascript && !matches!(kind, DotnetInProcess | PythonOfrep);
    match (flag, asked) {
        // openfeature-provider-ofrep, and the Java OFREP provider, which the Java GO Feature Flag provider resolves
        // with, refuse an integer as a float
        ("integer", "float") if matches!(kind, JavaOfrep | JavaGoff | PythonOfrep) => None,
        // the Java provider in process gives it as a float
        ("integer", "float") if kind == JavaInProcess => Some(json!(100.0)),
        ("integer", "float") => Some(json!(100)),
        // a number is one type in JavaScript; the Go provider in process cuts the fraction off
        ("float", "integer") if javascript => Some(json!(100.25)),
        ("float", "integer") if kind == GoInProcess => Some(json!(100)),
        ("boolean", "object") if takes_any_object => Some(json!(true)),
        ("string", "object") if takes_any_object => Some(json!("word")),
        ("integer", "object") if takes_any_object => Some(json!(100)),
        ("float", "object") if takes_any_object => Some(json!(100.25)),
        _ => None,
    }
}

/// The reason a non-member of a segment gets from the default rule: a provider that evaluates in process names it
/// `DEFAULT`, the relay `TARGETING_MATCH`.
///
/// Source: `TestProvider_segmentRule` in `provider_tests/go/inprocess_test.go` of semaphore's port of the suite, and the
/// in process providers at the versions of `versions.json`.
pub(crate) const fn outside_segment(kind: Kind) -> &'static str {
    if kind.in_process() {
        "DEFAULT"
    } else {
        "TARGETING_MATCH"
    }
}

/// The flags a change event names when `changed` alone changed: the Go and .NET providers that evaluate in process
/// name none.
///
/// Source: observed from those providers, at the versions of `versions.json`.
pub(crate) fn named(kind: Kind, changed: &str) -> Vec<String> {
    match kind {
        Kind::GoInProcess | Kind::DotnetInProcess => Vec::new(),
        _ => vec![changed.to_owned()],
    }
}

/// What the SDK of `kind` shows of a disabled flag whose own type is not the one asked.
pub(crate) fn disabled_mismatch(
    answers: &Answers,
    kind: Kind,
    default: Value,
) -> (Value, String, String) {
    let (reason, error_code) = disabled(answers, kind);
    (default, reason, error_code)
}

/// What the SDK of `kind` shows of the flag `flag` asked as `asked`.
pub(crate) fn mismatch(
    kind: Kind,
    flag: &str,
    asked: &str,
    default: Value,
) -> (Value, String, String) {
    if let Some(value) = handed_over(kind, flag, asked) {
        return (value, "STATIC".to_owned(), String::new());
    }
    let code = match (kind, flag, asked) {
        // the .NET OFREP provider, which the .NET GO Feature Flag provider resolves with, calls it a parse error
        (Kind::DotnetOfrep | Kind::DotnetGoff, ..) => "PARSE_ERROR",
        (Kind::DotnetInProcess, "float", "integer") => "GENERAL",
        _ => "TYPE_MISMATCH",
    };
    (default, "ERROR".to_owned(), code.to_owned())
}
