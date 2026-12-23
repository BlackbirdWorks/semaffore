//! The `retry` block of an exporter entry reaches the flusher (semaphore `bootstrap.ExporterRetry`, defaults of
//! `bootstrap/defaults.go`).

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::time::Duration;

use from_bootstrap::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::flush::{OnExhausted, RetrySettings};

#[tokio::test(start_paused = true)]
async fn every_value_of_the_retry_block_reaches_the_flusher() {
    let defaults = RetrySettings {
        max_attempts: 5,
        initial_backoff: Duration::from_millis(200),
        max_backoff: Duration::from_secs(5),
        max_elapsed: Duration::from_secs(30),
        on_exhausted: OnExhausted::Keep,
    };
    let cases = [
        ("no block", "", defaults),
        ("an empty block", ", retry: {}", defaults),
        (
            "five values, each its own",
            ", retry: {maxAttempts: 7, initialBackoff: 11ms, maxBackoff: 13s, maxElapsed: 17s, onExhausted: drop}",
            RetrySettings {
                max_attempts: 7,
                initial_backoff: Duration::from_millis(11),
                max_backoff: Duration::from_secs(13),
                max_elapsed: Duration::from_secs(17),
                on_exhausted: OnExhausted::Drop,
            },
        ),
        (
            "one value, the others are the defaults",
            ", retry: {maxElapsed: 19s, onExhausted: keep}",
            RetrySettings {
                max_elapsed: Duration::from_secs(19),
                ..defaults
            },
        ),
    ];
    for (name, retry, want) in cases {
        // nothing listens on the port: the start does not wait for the store of an exporter
        let yaml = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nexporters:\n  usage: {{kind: valkey, connection: v, eventType: usage{retry}}}\n"
        );
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
            .await
            .unwrap();
        let flusher = parts.flusher.unwrap();
        assert_eq!(flusher.settings().retry, want, "{name}");
    }
}
