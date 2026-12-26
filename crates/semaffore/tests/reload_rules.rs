//! A reload applies the file-only rules of the start: what they refuse, the next start refuses.

use semaffore::app::RunError;
use semaffore::reload::read_again;
use semaffore::wire::WireError;
use semaffore_config::{Bootstrap, Overrides};

// used by the library of this package
use clap as _;
use jiff as _;
use mimalloc as _;
use semaffore_core as _;
use semaffore_eval as _;
use semaffore_file as _;
use thiserror as _;
use tokio as _;
use tracing as _;
use tracing_subscriber as _;

const RUNNING: &str = "version: 2\nconnections:\n  one: {type: file, path: .}\n  cache: {type: valkey, addresses: [\"127.0.0.1:6379\"]}\nflagSets:\n  sources:\n    - {connection: one, prefix: src/}\n";

#[tokio::test]
async fn a_reload_applies_the_rules_of_the_start() {
    struct Case {
        name: &'static str,
        added: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "an exporter that counts in no bucket",
            added: "exporters:\n  counts: {kind: valkey, eventType: usage, connection: cache, hourlyBuckets: false, dailyBuckets: false}\n",
            want: "hourlyBuckets and dailyBuckets cannot both be false",
        },
        Case {
            name: "an exporter on a connection that is no valkey",
            added: "exporters:\n  counts: {kind: valkey, eventType: usage, connection: one}\n",
            want: "connection must name a valkey connection",
        },
    ];
    let running = Bootstrap::from_yaml_with(RUNNING, &Overrides::default()).expect("running");
    let dir = tempfile::tempdir().expect("folder");
    let file = dir.path().join("bootstrap.yaml");
    for case in cases {
        tokio::fs::write(&file, format!("{RUNNING}{}", case.added))
            .await
            .expect("written");
        let read = read_again(&file, &Overrides::default(), &running, &|_| None).await;
        let told = match read {
            Err(RunError::Wire(WireError::Exporter(name, what))) => Some((name, what)),
            _ => None,
        };
        assert_eq!(
            told,
            Some(("counts".to_owned(), case.want)),
            "{}",
            case.name
        );
    }
}

/// The start refuses a `file` connection whose folder is not there, so a reload does too.
#[tokio::test]
async fn a_reload_refuses_a_file_connection_without_its_folder() {
    let running = Bootstrap::from_yaml_with(RUNNING, &Overrides::default()).expect("running");
    let dir = tempfile::tempdir().expect("folder");
    let file = dir.path().join("bootstrap.yaml");
    let gone = dir.path().join("gone");
    let changed = RUNNING.replace("path: .", &format!("path: '{}'", gone.display()));
    tokio::fs::write(&file, changed).await.expect("written");
    let read = read_again(&file, &Overrides::default(), &running, &|_| None).await;
    let told = match read {
        Err(RunError::Wire(WireError::NoRoot(name))) => Some(name),
        _ => None,
    };
    assert_eq!(told.as_deref(), Some("one"));
}
