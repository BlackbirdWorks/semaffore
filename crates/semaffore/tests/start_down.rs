//! A Valkey connection that is down does not hold the start (Go: `startup: skip` does not wait for the store, the
//! start-up check only reports). The clock is the paused one of the runtime: the row reads no real time.

#![cfg(test)]

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_valkey::DISCOVERY_BOUND;

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_holds_the_start_for_no_more_than_the_discovery_bound() {
    // 192.0.2.1 is a documentation address (TEST-NET-1): nothing answers there
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"192.0.2.1:6379\"]}\nexporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
    // one connection, looked at for the segments and one for the exporter
    let waited = started.elapsed();
    assert!(
        waited <= DISCOVERY_BOUND.saturating_mul(2),
        "the start waited {waited:?} for a store that is down"
    );
    assert!(
        parts.waits.is_empty(),
        "skip is the default: nothing is waited for"
    );
}
