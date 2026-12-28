//! The `client` block of a Valkey connection takes no option that has a setting of its own, and no credential.

use base64::Engine as _;
use semaffore_config::{Bootstrap, Overrides};

// used by the library of this package
use jiff as _;
use proptest as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;
use yaml_serde as _;

/// The store password of this test, base64.
const MARKER_B64: &str = "bWFya2VyLXNlY3JldC00MQ==";

#[test]
fn an_option_with_a_setting_of_its_own_is_refused() {
    struct Case {
        name: &'static str,
        option: &'static str,
        want: &'static str,
    }
    let nested = [
        ("Dialer: {Timeout: 5s}", "Dialer.Timeout"),
        ("dialer: {timeout: 5s}", "dialer.timeout"),
    ];
    for (block, path) in nested {
        let text = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{{block}}}}}\n  f: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: f, prefix: src/}}\n"
        );
        let told = Bootstrap::from_yaml_with(&text, &Overrides::default())
            .err()
            .map(|error| error.to_string());
        let want = format!("connections.v.client.{path}: use timeouts.connect");
        assert_eq!(
            told.as_ref().map(|told| told.ends_with(&want)),
            Some(true),
            "{block}: {told:?}"
        );
    }
    let cases = [
        Case {
            name: "a password",
            option: "Password",
            want: "a secret is never written inline: use password (a secret reference)",
        },
        Case {
            name: "with a small first letter",
            option: "password",
            want: "a secret is never written inline: use password (a secret reference)",
        },
        Case {
            name: "a user name",
            option: "Username",
            want: "use username",
        },
        Case {
            name: "the TLS settings",
            option: "tlsConfig",
            want: "use tls",
        },
        Case {
            name: "the write timeout",
            option: "ConnWriteTimeout",
            want: "use timeouts.io",
        },
    ];
    let marker = base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default();
    for case in cases {
        let text = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{{}: '{marker}'}}}}\n  f: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: f, prefix: src/}}\n",
            case.option
        );
        let told = Bootstrap::from_yaml_with(&text, &Overrides::default())
            .err()
            .map(|error| error.to_string());
        let want = format!("connections.v.client.{}: {}", case.option, case.want);
        assert_eq!(
            told.as_ref()
                .map(|told| (told.ends_with(&want), told.contains(&marker))),
            Some((true, false)),
            "{}: {told:?}",
            case.name
        );
    }
}

#[test]
fn an_unknown_key_of_the_client_block_is_refused() {
    struct Case {
        name: &'static str,
        block: &'static str,
        /// The end of the refusal; `None` for a block that loads.
        want: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "a misspelt option",
            block: "maxFlushDeley: 'MARKER'",
            want: Some(
                "client.maxFlushDeley: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, azFromInfo",
            ),
        },
        Case {
            name: "a misspelt option of the dialer",
            block: "Dialer: {KeepAlve: 'MARKER'}",
            want: Some(
                "client.Dialer.KeepAlve: unknown key; the nearest names are keepAlive, resolver, keepAliveConfig",
            ),
        },
        Case {
            name: "a misspelt option of the resolver",
            block: "dialer: {resolver: {preferGoo: 'MARKER'}}",
            want: Some(
                "client.dialer.resolver.preferGoo: unknown key; the nearest names are preferGo, strictErrors",
            ),
        },
        Case {
            name: "an option of the resolver that YAML cannot carry",
            block: "Dialer: {Resolver: {Dial: 'MARKER'}}",
            want: Some("client.Dialer.Resolver.Dial: cannot be set from YAML (func)"),
        },
        Case {
            name: "a value written into the name",
            block: "maxFlushDelay:MARKER",
            want: Some(
                "client.maxFlushDelay: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, clusterOption",
            ),
        },
        Case {
            name: "an option that YAML cannot carry",
            block: "dialFn: 'MARKER'",
            want: Some("client.dialFn: cannot be set from YAML (func)"),
        },
        Case {
            name: "options that valkey-go has, under both spellings",
            block: "MaxFlushDelay: 1ms, clientName: a, dialer: {KeepAlive: 5s, keepAliveConfig: {Idle: 5s}, resolver: {PreferGo: true, strictErrors: true}}",
            want: None,
        },
    ];
    let marker = base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default();
    for case in cases {
        let block = case.block.replace("MARKER", &marker);
        let text = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{{block}}}}}\n  f: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: f, prefix: src/}}\n"
        );
        let told = Bootstrap::from_yaml_with(&text, &Overrides::default())
            .err()
            .map(|error| error.to_string());
        match case.want {
            Some(want) => assert_eq!(
                told.as_ref().map(|told| (
                    told.ends_with(&format!("connections.v.{want}")),
                    told.contains(&marker)
                )),
                Some((true, false)),
                "{}: {told:?}",
                case.name
            ),
            None => assert_eq!(told, None, "{}", case.name),
        }
    }
}
