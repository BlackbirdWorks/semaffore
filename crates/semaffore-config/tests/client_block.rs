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

/// `marker-secret-41`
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
