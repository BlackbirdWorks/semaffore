//! A Valkey connection that is down does not hold the start (Go: `startup: skip` does not wait for the store, the
//! start-up check only reports). The clock is the paused one of the runtime: the row reads no real time.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::time::Duration;

use from_bootstrap::from_bootstrap;
use rstest::rstest;

/// An address that does not answer and one that refuses (nothing listens on the port; GLIDE keeps trying inside its
/// connect) are held to the same bound: the start waits for neither, and the relay still starts with its exporter.
#[rstest]
// 192.0.2.1 is a documentation address (TEST-NET-1): nothing answers there
#[case::a_store_that_is_down("192.0.2.1:6379")]
#[case::a_store_that_refuses_the_connection("127.0.0.1:1")]
#[tokio::test(start_paused = true)]
async fn the_start_waits_for_no_time_for_a_store(#[case] address: &str) {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{address}\"]}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nexporters:\n  usage: {{kind: valkey, connection: v, eventType: usage}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let started = tokio::time::Instant::now();
    let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
        .await
        .unwrap();
    let waited = started.elapsed();
    assert_eq!(waited, Duration::ZERO, "the start waited for the store");
    assert!(
        parts.waits.is_empty(),
        "skip is the default: nothing is waited for"
    );
    assert!(
        parts.flushers.len() == 1,
        "the exporter is there, its store is not"
    );
}
