//! A wrong exporter setting refuses the start.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use from_bootstrap::from_bootstrap;
use semaffore::wire::WireError;
use semaffore_config::Bootstrap;

const BASE: &str = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n";

#[tokio::test]
async fn an_exporter_setting_that_is_not_served_refuses_the_start_with_a_message() {
    let rows = [
        (
            "both buckets off",
            "  a: {kind: valkey, connection: v, eventType: usage, hourlyBuckets: false, dailyBuckets: false}\n",
            "cannot both be false",
        ),
        (
            "a brace in the prefix",
            "  a: {kind: valkey, connection: v, eventType: usage, keyPrefix: \"a{b\"}\n",
            "keyPrefix",
        ),
    ];
    for (row, exporters, text) in rows {
        let bootstrap = Bootstrap::from_yaml(&format!("{BASE}{exporters}")).unwrap();
        let Err(err) = from_bootstrap(&bootstrap, &|_| None).await else {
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
    assert!(from_bootstrap(&bootstrap, &|_| None).await.is_ok());
}
