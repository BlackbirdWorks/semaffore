//! The checks of the harness itself: what a row compares must be able to fail.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

use rstest::rstest;
use serde_json::{Value, json};

use crate::relay_process;
use crate::scenarios::{Catalog, Feature};
use crate::{Kind, deviations, difference, versions};

/// An SDK that shows a metadata entry the scenario says the relay leaves out fails its row, also for a scenario that
/// expects no entry at all.
#[rstest]
#[case::remote(Kind::JsServer)]
#[case::in_process(Kind::GoInProcess)]
fn a_metadata_key_that_must_be_absent_is_reported(#[case] kind: Kind) {
    let catalog = Catalog::load();
    let answers = deviations::Answers::load();
    let scenario = catalog
        .scenarios(Feature::Targeting)
        .into_iter()
        .find(|scenario| scenario.name == "targeting rule miss falls to the default rule")
        .unwrap();
    let mut got = deviations::want(&answers, kind, &scenario);
    assert_eq!(difference(&answers, kind, &scenario, &got), None);
    got.flag_metadata
        .insert("semaphore_defaultRule".to_owned(), json!(true));
    assert!(difference(&answers, kind, &scenario, &got).is_some());
}

/// A driver that reports one provider as often as it has kinds does not pass for all of them.
#[rstest]
#[should_panic(expected = "the driver does not report kind")]
fn a_repeated_provider_is_not_every_provider() {
    let table: Value = serde_json::from_str(versions::VERSIONS).unwrap();
    let providers = table["go"].as_array().unwrap();
    let repeated = vec![providers[0].clone(); providers.len()];
    versions::check("go", &json!({ "providers": repeated }).to_string());
}

/// A process that ignores SIGTERM does not hold up the test: it is killed once the bound has passed.
#[rstest]
fn a_relay_that_ignores_sigterm_is_killed() {
    // ignores the signal, says so, and then waits for input that never comes
    let mut child = Command::new("sh")
        .args(["-c", "trap '' TERM; echo ready; read line"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut said)
        .unwrap();
    assert_eq!(said, "ready\n");
    let _input = child.stdin.take();
    let target = Some(child.id());
    let clean = relay_process::end(&mut child, target, Duration::from_millis(100));
    assert!(!clean);
    assert!(child.try_wait().unwrap().is_some());
}
