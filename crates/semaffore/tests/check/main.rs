//! `semaffore check` through the built binary: one row for each class of problem, and the same files given to the
//! loader of the relay, which must accept what the command accepts and refuse what it refuses.

#![cfg(test)]

#[path = "../common/refused_exporters.rs"]
pub mod refused_exporters;
#[path = "../common/refused_s3.rs"]
pub mod refused_s3;

#[cfg(test)]
mod aliases;
#[cfg(test)]
pub mod bootstrap;
#[cfg(test)]
mod faults;
#[cfg(test)]
pub mod files;
#[cfg(test)]
mod folders;
#[cfg(test)]
pub mod matrix;
#[cfg(test)]
mod start;
#[cfg(test)]
mod told;
#[cfg(test)]
mod whole;

use base64::Engine as _;
use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_config::Overrides;
use semaffore_core::Loader;
use semaffore_core::Registry;
use semaffore_core::Schedule;
use semaffore_core::Spread;
use semaffore_core::Status;
use semaffore_core::TimerWaiter;
use semaffore_core::Waiter;
use semaffore_core::run_lanes;
use semaffore_testhelpers::clear_environment;
use semaffore_testhelpers::test_timeout;
use std::process::Command;
use std::sync::Arc;
use tokio::sync::watch;

const BOOTSTRAP: &str = "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
const PUBLIC: &str = "public: true\n";
const FLAG: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
/// The marker API key that no output may hold, base64.
const MARKER_B64: &str = "bWFya2VyLWtleS16cTgx";
/// The API key of set a, base64.
const KEY_A_B64: &str = "a2V5LW9mLWE=";
/// The API key of set b, base64.
const KEY_B_B64: &str = "a2V5LW9mLWI=";
/// The words the start logs, which a check must say too.
const DEFINED_TWICE: &str = "a segment name is defined twice";
const UNDEFINED_SEGMENT: &str = "the rule uses a segment that is not defined: it matches nobody";
const REJECTED_DEFINITIONS: &str = "dynamic segment definitions rejected: the connections cannot serve them, the others are applied";
/// A flag whose rule names the segment `beta`.
const RULED: &str = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n  defaultRule: {variation: a}\n";

fn decoded(key: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(key)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn marker() -> String {
    decoded(MARKER_B64)
}

/// Set in the process that the panic row starts: it is the one that panics.
const PANIC_CHILD: &str = "SEMAFFORE_CHECK_PANIC_CHILD";

/// The row runs itself again: the hook writes to the standard error of the process, which a test cannot read of itself.
#[test]
fn a_panic_under_the_hook_of_the_program_tells_its_location_and_not_its_message() {
    if std::env::var_os(PANIC_CHILD).is_some() {
        semaffore::app::under_panic_hook(|| panic!("cannot use apiKeys {}", marker()));
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "a_panic_under_the_hook_of_the_program_tells_its_location_and_not_its_message",
            "--exact",
            "--nocapture",
        ])
        .env(PANIC_CHILD, "1")
        .output()
        .unwrap();
    let out = String::from_utf8(child.stdout).unwrap();
    let err = String::from_utf8(child.stderr).unwrap();
    let location = err.contains("panic at ") && err.contains("main.rs:");
    let marker_told = out.contains(&marker()) || err.contains(&marker());
    assert_eq!(
        (child.status.success(), location, marker_told),
        (false, true, false)
    );
}

struct Ran {
    code: Option<i32>,
    out: String,
    err: String,
}

fn run(args: &[&str]) -> Ran {
    run_with_variables(args, &[])
}

fn run_with_variables(args: &[&str], variables: &[(&str, &str)]) -> Ran {
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .envs(variables.iter().copied())
        .arg("check")
        .args(args)
        .output()
        .unwrap();
    Ran {
        code: output.status.code(),
        out: String::from_utf8(output.stdout).unwrap(),
        err: String::from_utf8(output.stderr).unwrap(),
    }
}

/// Whether the relay, its parts wired from the bootstrap file and its lanes run as the start runs them, serves every
/// flag set file with no problem; then each problem as `/info` lists it, and what it logged.
async fn relay_accepts(bootstrap: &str, set_files: usize) -> (bool, Vec<String>, String) {
    let logs = semaffore_testhelpers::capture_logs();
    let bootstrap = Bootstrap::from_yaml_with(bootstrap, &Overrides::default()).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup)
    .with_max_objects(parts.max_objects)
    .with_refused_span_headers(&parts.refused_span_headers);
    let (stop, stopped) = watch::channel(false);
    let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    let schedule = Schedule {
        settings: parts.poll,
        waits: (Arc::clone(&waiter), waiter),
        spread: Spread::new(1),
    };
    let running = tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
    let mut passes = status.subscribe();
    tokio::time::timeout(test_timeout(), passes.wait_for(|passes| *passes >= 1))
        .await
        .unwrap()
        .unwrap();
    let invalid = status.report().place.invalid.clone();
    let accepts = invalid.is_empty() && registry.load().sets().count() == set_files;
    stop.send_replace(true);
    running.await.unwrap();
    // each as `/info` lists it
    let lines = invalid
        .iter()
        .map(|file| format!("error: {}: {}", file.file, file.reason))
        .collect();
    (accepts, lines, logs.text())
}

/// The flags or segments object that a line of `/info` blames for a refused flag set.
fn object_of(line: &str) -> Option<&str> {
    let (_, rest) = line
        .split_once(": flags control/")
        .or_else(|| line.split_once(": segments control/"))?;
    rest.split_once(": ").map(|(key, _)| key)
}

struct Case {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    code: i32,
    // each is a part of one line of standard error
    err: &'static [&'static str],
}

fn set(keys: &str, flags: &str) -> String {
    format!("{keys}flags:\n  - key: {flags}\n")
}

fn one(flags: &str) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set(PUBLIC, "flags/a.yaml")),
        ("flags/a.yaml", flags.to_owned()),
    ]
}

fn two(first: (&str, &str), second: (&str, &str)) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set(first.0, "flags/a.yaml")),
        ("flagsets/b.yaml", set(second.0, "flags/b.yaml")),
        ("flags/a.yaml", first.1.to_owned()),
        ("flags/b.yaml", second.1.to_owned()),
    ]
}
