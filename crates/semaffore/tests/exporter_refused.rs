//! An exporter setting that this relay cannot honour refuses the start: counts are never dropped silently.

#![cfg(test)]

use semaffore::wire::{WireError, from_bootstrap};
use semaffore_config::Bootstrap;
use semaffore_testhelpers::capture_logs;

const BASE: &str = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n";

#[tokio::test]
async fn an_exporter_setting_that_is_not_served_refuses_the_start_with_a_message() {
    let rows = [
        (
            "two exporters",
            "  a: {kind: valkey, connection: v, eventType: usage}\n  b: {kind: valkey, connection: v, eventType: usage}\n",
            "only one exporter",
        ),
        (
            "no event type",
            "  a: {kind: valkey, connection: v}\n",
            "eventType must be usage",
        ),
        (
            "both buckets off",
            "  a: {kind: valkey, connection: v, eventType: usage, hourlyBuckets: false, dailyBuckets: false}\n",
            "cannot both be false",
        ),
        (
            "block policy",
            "  a: {kind: valkey, connection: v, eventType: usage, overflowPolicy: block}\n",
            "overflowPolicy",
        ),
        (
            "a brace in the prefix",
            "  a: {kind: valkey, connection: v, eventType: usage, keyPrefix: \"a{b\"}\n",
            "keyPrefix",
        ),
    ];
    for (row, exporters, text) in rows {
        let bootstrap = Bootstrap::from_yaml(&format!("{BASE}{exporters}")).unwrap();
        let Err(err) = from_bootstrap(&bootstrap).await else {
            panic!("{row}: the start was not refused");
        };
        assert!(matches!(err, WireError::Exporter(..)), "{row}: {err}");
        assert!(err.to_string().contains(text), "{row}: {err}");
    }
}

/// `meta` is a key of every exporter in semaphore and only its webhook exporter uses it: a Valkey usage exporter takes
/// the key and starts, as semaphore does.
#[tokio::test]
async fn meta_is_a_known_key_of_the_exporter_and_the_start_goes_on() {
    let yaml = format!(
        "{BASE}  a: {{kind: valkey, connection: v, eventType: usage, meta: {{team: a}}}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    assert_eq!(
        bootstrap
            .exporters
            .get("a")
            .unwrap()
            .meta
            .get("team")
            .map(String::as_str),
        Some("a")
    );
    assert!(from_bootstrap(&bootstrap).await.is_ok());
}

/// `readConnection` types as in semaphore, where it names the connection of the usage read route: a bootstrap written
/// for semaphore starts, the key has no effect and one warning line says so.
#[tokio::test]
async fn read_connection_is_accepted_with_one_warning_at_the_start() {
    let log = capture_logs();
    let yaml = format!(
        "{BASE}  a: {{kind: valkey, connection: v, readConnection: v, eventType: usage}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    assert!(from_bootstrap(&bootstrap).await.is_ok());
    let text = log.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|l| l.contains("readConnection"))
        .collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines[0].contains("no usage read route"), "{text}");
}
