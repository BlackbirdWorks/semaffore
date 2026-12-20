//! A Valkey connection with `sentinel` is refused at validation: the GLIDE client has no Sentinel discovery.

use semaffore_config::{Bootstrap, ConfigError};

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
        let got = Bootstrap::from_yaml(&yaml);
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
