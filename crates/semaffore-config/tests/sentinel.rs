//! A Valkey connection with `sentinel` is refused at validation: the GLIDE client has no Sentinel discovery.

use semaffore_config::ConfigError;

#[test]
fn sentinel_is_refused_naming_the_limit() {
    struct Row {
        name: &'static str,
        connection: &'static str,
        refused: bool,
    }
    let rows = [
        Row {
            name: "addresses only",
            connection: "{type: valkey, addresses: ['127.0.0.1:6379']}",
            refused: false,
        },
        Row {
            name: "sentinel alone",
            connection: "{type: valkey, sentinel: {addresses: ['127.0.0.1:26379'], masterName: m}}",
            refused: true,
        },
        Row {
            name: "sentinel with addresses",
            connection: "{type: valkey, addresses: ['127.0.0.1:6379'], sentinel: {addresses: ['127.0.0.1:26379'], masterName: m}}",
            refused: true,
        },
    ];
    for row in rows {
        let yaml = format!(
            "version: 2\nconnections:\n  vk: {}\nflagSets:\n  sources:\n    - {{connection: vk}}\n",
            row.connection
        );
        let got = semaffore_testhelpers::bootstrap(&yaml);
        if row.refused {
            match got {
                Err(ConfigError::NotSupported { key }) => {
                    assert!(
                        key.starts_with("connections.vk.sentinel"),
                        "{}: {key}",
                        row.name
                    );
                    assert!(key.contains("GLIDE"), "{}: {key}", row.name);
                }
                other => panic!("{}: {other:?}", row.name),
            }
        } else {
            assert!(got.is_ok(), "{}: {got:?}", row.name);
        }
    }
}

/// Semaphore refuses every `client` setting that reads from replicas (`valkeydial`, "replica reads can deliver an older
/// flag state"), so no relay reads from a replica.
#[test]
fn replica_read_settings_of_the_client_block_are_refused() {
    let settings = [
        "ReplicaOnly: true",
        "replicaOnly: true",
        "SendToReplicas: true",
        "ReplicaSelector: true",
        "ReadNodeSelector: true",
    ];
    for setting in settings {
        let yaml = format!(
            "version: 2\nconnections:\n  vk: {{type: valkey, addresses: ['127.0.0.1:6379'], client: {{{setting}}}}}\nflagSets:\n  sources:\n    - {{connection: vk}}\n"
        );
        let name = setting.split(':').next().unwrap_or_default();
        match semaffore_testhelpers::bootstrap(&yaml) {
            Err(ConfigError::NotSupported { key }) => assert!(
                key.starts_with(&format!("connections.vk.client.{name}")),
                "{setting}: {key}"
            ),
            other => panic!("{setting}: {other:?}"),
        }
    }
}
