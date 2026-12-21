//! A Valkey connection that is down does not hold the start (Go: `startup: skip` does not wait for the store, the
//! start-up check only reports). The clock is the paused one of the runtime: the row reads no real time.

#![cfg(test)]

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_valkey::DISCOVERY_BOUND;

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_holds_the_start_for_no_more_than_the_discovery_bound() {
    // 192.0.2.1 is a documentation address (TEST-NET-1): nothing answers there
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"192.0.2.1:6379\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
    // the connection is built twice (as a segment store and as the exporter's own client), each look bounded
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

/// A refused connection (nothing listens on the port; GLIDE keeps trying inside its connect) is held to the same bound,
/// and the relay still starts.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_the_connection_is_held_to_the_same_bound_and_does_not_stop_the_start()
{
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
    let waited = started.elapsed();
    assert!(
        waited <= DISCOVERY_BOUND.saturating_mul(2),
        "waited {waited:?}"
    );
    assert!(parts.waits.is_empty());
    assert!(
        parts.flusher.is_some(),
        "the exporter is there, its store is not"
    );
}
