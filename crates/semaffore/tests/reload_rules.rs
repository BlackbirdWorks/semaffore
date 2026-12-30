//! A reload applies the file-only rules of the start: what they refuse, the next start refuses.

use rstest::rstest;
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

#[rstest]
#[case::an_exporter_that_counts_in_no_bucket(
    "exporters:\n  counts: {kind: valkey, eventType: usage, connection: cache, hourlyBuckets: false, dailyBuckets: false}\n",
    "hourlyBuckets and dailyBuckets cannot both be false"
)]
#[case::an_exporter_on_a_connection_that_is_no_valkey(
    "exporters:\n  counts: {kind: valkey, eventType: usage, connection: one}\n",
    "connection must name a valkey connection"
)]
#[tokio::test]
async fn a_reload_applies_the_rules_of_the_start(#[case] added: &str, #[case] want: &str) {
    let running = Bootstrap::from_yaml_with(RUNNING, &Overrides::default()).expect("running");
    let dir = tempfile::tempdir().expect("folder");
    let file = dir.path().join("bootstrap.yaml");
    tokio::fs::write(&file, format!("{RUNNING}{added}"))
        .await
        .expect("written");
    let read = read_again(&file, &Overrides::default(), &running, &|_| None).await;
    let told = match read {
        Err(RunError::Wire(WireError::Exporter(name, what))) => Some((name, what)),
        _ => None,
    };
    assert_eq!(told, Some(("counts".to_owned(), want)));
}
