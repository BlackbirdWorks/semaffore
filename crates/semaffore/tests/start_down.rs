//! A Valkey connection that is down does not hold the start (Go: `startup: skip` does not wait for the store, the
//! start-up check only reports). The clock is the paused one of the runtime: the row reads no real time.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::time::Duration;

use from_bootstrap::from_bootstrap;
use semaffore_config::Bootstrap;

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_holds_the_start_for_no_time() {
    // 192.0.2.1 is a documentation address (TEST-NET-1): nothing answers there
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"192.0.2.1:6379\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
        .await
        .unwrap();
    let waited = started.elapsed();
    assert_eq!(
        waited,
        Duration::ZERO,
        "the start waited for a store that is down"
    );
    assert!(
        parts.waits.is_empty(),
        "skip is the default: nothing is waited for"
    );
}

/// A refused connection (nothing listens on the port; GLIDE keeps trying inside its connect) is held to the same bound,
/// and the relay still starts.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_the_connection_holds_the_start_for_no_time() {
    let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n";
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
        .await
        .unwrap();
    let waited = started.elapsed();
    assert_eq!(
        waited,
        Duration::ZERO,
        "the start waited for a refused store"
    );
    assert!(parts.waits.is_empty());
    assert!(
        parts.flusher.is_some(),
        "the exporter is there, its store is not"
    );
}
