//! A Valkey connection with `sentinel` is refused at validation: the GLIDE client has no Sentinel discovery.

use rstest::rstest;
use semaffore_config::ConfigError;

#[rstest]
#[case::addresses_only("{type: valkey, addresses: ['127.0.0.1:6379']}", false)]
#[case::sentinel_alone(
    "{type: valkey, sentinel: {addresses: ['127.0.0.1:26379'], masterName: m}}",
    true
)]
#[case::sentinel_with_addresses(
    "{type: valkey, addresses: ['127.0.0.1:6379'], sentinel: {addresses: ['127.0.0.1:26379'], masterName: m}}",
    true
)]
fn from_yaml_with_sentinel_is_refused_naming_the_limit(
    #[case] connection: &str,
    #[case] refused: bool,
) {
    let yaml = format!(
        "version: 2\nconnections:\n  vk: {connection}\nflagSets:\n  sources:\n    - {{connection: vk}}\n"
    );
    let got = semaffore_testhelpers::bootstrap(&yaml);
    if refused {
        match got {
            Err(ConfigError::NotSupported { key }) => {
                assert!(key.starts_with("connections.vk.sentinel"), "{key}");
                assert!(key.contains("GLIDE"), "{key}");
            }
            other => panic!("{other:?}"),
        }
    } else {
        assert!(got.is_ok(), "{got:?}");
    }
}

/// Semaphore refuses every `client` setting that reads from replicas (`valkeydial`, "replica reads can deliver an older
/// flag state"), so no relay reads from a replica.
#[rstest]
#[case::replica_only_upper("ReplicaOnly: true")]
#[case::replica_only("replicaOnly: true")]
#[case::send_to_replicas("SendToReplicas: true")]
#[case::replica_selector("ReplicaSelector: true")]
#[case::read_node_selector("ReadNodeSelector: true")]
fn from_yaml_with_replica_read_settings_of_the_client_block_are_refused(#[case] setting: &str) {
    let yaml = format!(
        "version: 2\nconnections:\n  vk: {{type: valkey, addresses: ['127.0.0.1:6379'], client: {{{setting}}}}}\nflagSets:\n  sources:\n    - {{connection: vk}}\n"
    );
    match semaffore_testhelpers::bootstrap(&yaml) {
        Err(ConfigError::NotSupported { key }) => {
            let option = setting.split(':').next().unwrap_or_default();
            assert!(
                key.starts_with(&format!("connections.vk.client.{option} ")),
                "{key}"
            );
        }
        other => panic!("{other:?}"),
    }
}
