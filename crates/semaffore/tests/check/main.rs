//! `semaffore check` through the built binary: one case for each class of problem, and the same files given to the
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
mod files;
#[cfg(test)]
mod folders;
#[cfg(test)]
mod matrix;
#[cfg(test)]
mod start;
#[cfg(test)]
mod told;
#[cfg(test)]
mod whole;

use base64::Engine as _;
use rstest::rstest;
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
use semaffore_testhelpers::write_file;
use std::collections::BTreeMap;
use std::path::Path;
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
#[rstest]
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
    run_in(Path::new("."), args, variables)
}

fn run_in(folder: &Path, args: &[&str], variables: &[(&str, &str)]) -> Ran {
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .current_dir(folder)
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

fn set(keys: &str, flags: &str) -> String {
    format!("{keys}flags:\n  - key: {flags}\n")
}

fn one(flags: &str) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set(PUBLIC, "flags/a.yaml")),
        ("flags/a.yaml", flags.to_owned()),
    ]
}

/// One case of a table: the files of the folder, and what a check of them says.
///
/// The bootstrap file is `BOOTSTRAP` unless `files` gives another. In the text of a fixture `$ROOT` is the folder,
/// `$MARKER`, `$KEY_A` and `$KEY_B` are the keys.
#[derive(serde::Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Fixture {
    files: BTreeMap<String, String>,
    /// The arguments; the bootstrap file and the folder when not given.
    args: Option<Vec<String>>,
    env: BTreeMap<String, String>,
    code: Option<i32>,
    /// Every line of standard error, the folder stripped.
    lines: Vec<String>,
    /// Each a part of standard error.
    told: Vec<String>,
    untold: Vec<String>,
    /// Each no part of standard output.
    untold_out: Vec<String>,
    /// Each the end of a line.
    ends: Vec<String>,
    /// Each the start of no line.
    no_line_starts: Vec<String>,
    /// How often a part is in standard error.
    counts: BTreeMap<String, usize>,
    /// In how many lines a part is at least.
    at_least: BTreeMap<String, usize>,
}

impl Fixture {
    /// What of the run is not as the fixture says.
    fn differences(&self, ran: &Ran) -> Vec<String> {
        let mut wrong = Vec::new();
        if self.code.is_some() && self.code != ran.code {
            wrong.push(format!("code {:?}, not {:?}", ran.code, self.code));
        }
        let missed = self.told.iter().filter(|part| !ran.err.contains(*part));
        wrong.extend(missed.map(|part| format!("not told: {part}")));
        let extra = self.untold.iter().filter(|part| ran.err.contains(*part));
        wrong.extend(extra.map(|part| format!("told: {part}")));
        let printed = self
            .untold_out
            .iter()
            .filter(|part| ran.out.contains(*part));
        wrong.extend(printed.map(|part| format!("printed: {part}")));
        let ends = |end: &&String| !ran.err.lines().any(|line| line.ends_with(*end));
        let open = self.ends.iter().filter(ends);
        wrong.extend(open.map(|end| format!("no line ends with: {end}")));
        let starts = |start: &&String| ran.err.lines().any(|line| line.starts_with(*start));
        let started = self.no_line_starts.iter().filter(starts);
        wrong.extend(started.map(|start| format!("a line starts with: {start}")));
        for (part, want) in &self.counts {
            let got = ran.err.matches(part).count();
            if got != *want {
                wrong.push(format!("{got} times, not {want}: {part}"));
            }
        }
        for (part, want) in &self.at_least {
            let got = ran.err.lines().filter(|line| line.contains(part)).count();
            if got < *want {
                wrong.push(format!("{got} lines, under {want}: {part}"));
            }
        }
        wrong
    }
}

/// Writes the folder of a fixture and runs a check in it.
fn run_fixture(text: &str) -> (Fixture, Ran, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let text = text
        .replace("$ROOT", root)
        .replace("$MARKER", &marker())
        .replace("$KEY_A", &decoded(KEY_A_B64))
        .replace("$KEY_B", &decoded(KEY_B_B64));
    let fixture: Fixture = yaml_serde::from_str(&text).unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    for (name, content) in &fixture.files {
        write_file(dir.path(), name, content);
    }
    let args = fixture
        .args
        .clone()
        .unwrap_or_else(|| vec![format!("{root}/bootstrap.yaml"), root.to_owned()]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let variables: Vec<(&str, &str)> = fixture
        .env
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let ran = run_in(dir.path(), &args, &variables);
    (fixture, ran, dir)
}

/// Whether a line of the output tells `want`, `error: file: reason`: a rule of a set file has its line and key path
/// between the two.
fn tells(err: &str, want: &str) -> bool {
    let (file, reason) = want
        .rsplit_once(".yaml: ")
        .map_or((want, ""), |(file, reason)| (file, reason));
    err.lines().any(|line| {
        line.contains(want)
            || (!reason.is_empty() && line.starts_with(file) && line.contains(reason))
    })
}
