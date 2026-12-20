//! A configured exporter whose adapter is not wired refuses the start: counts are never dropped silently.

#![cfg(test)]

use semaffore::wire::{WireError, from_bootstrap};
use semaffore_config::Bootstrap;

#[tokio::test]
async fn a_configured_exporter_refuses_the_start_with_a_message() {
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\nexporters:\n  usage: {kind: valkey, connection: v}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let Err(err) = from_bootstrap(&bootstrap).await else {
        panic!("the start was not refused");
    };
    assert!(matches!(err, WireError::ExporterNotBuilt(ref name) if name == "usage"));
    assert!(err.to_string().contains("not built yet"), "{err}");
}
