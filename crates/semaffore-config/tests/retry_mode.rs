//! `client.retryMode` of an S3 connection: standard (default) or adaptive, anything else refused at validation.

use semaffore_config::{Bootstrap, ConfigError};

fn with_client(client: &str) -> Result<Bootstrap, ConfigError> {
    Bootstrap::from_yaml(&format!(
        "version: 2\nconnections:\n  s3: {{type: s3, region: us-east-1, bucket: b, client: {client}}}\nflagSets:\n  sources:\n    - {{connection: s3, prefix: sets/}}\n"
    ))
}

#[test]
fn the_retry_mode_is_standard_or_adaptive() {
    struct Row {
        name: &'static str,
        client: &'static str,
        want: Option<&'static str>,
    }
    let rows = [
        Row {
            name: "none",
            client: "{}",
            want: None,
        },
        Row {
            name: "standard",
            client: "{retryMode: standard}",
            want: None,
        },
        Row {
            name: "empty is the default (`TestFactory_Set_ClientSectionRefused`: the switch has a \"\" case)",
            client: "{retryMode: \"\"}",
            want: None,
        },
        Row {
            name: "adaptive",
            client: "{retryMode: adaptive}",
            want: None,
        },
        Row {
            name: "unknown",
            client: "{retryMode: bogus}",
            want: Some(
                "connections.s3.client.retryMode: invalid client setting: expected standard or adaptive",
            ),
        },
        Row {
            name: "not a string",
            client: "{retryMode: 3}",
            want: Some(
                "connections.s3.client.retryMode: invalid client setting: expected standard or adaptive",
            ),
        },
    ];
    for row in rows {
        let got = with_client(row.client).err().map(|e| e.to_string());
        assert_eq!(got.as_deref(), row.want, "{}", row.name);
    }
}
