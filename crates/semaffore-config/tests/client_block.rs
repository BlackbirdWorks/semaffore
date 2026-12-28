//! The `client` block of a Valkey connection takes no option that has a setting of its own, and no credential.

use base64::Engine as _;
use rstest::rstest;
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

fn marker() -> String {
    base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default()
}

/// The refusal of a Valkey connection with this `client` block, `None` when the file loads.
fn refusal(block: &str) -> Option<String> {
    let text = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{{block}}}}}\n  f: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: f, prefix: src/}}\n"
    );
    Bootstrap::from_yaml_with(&text, &Overrides::default())
        .err()
        .map(|error| error.to_string())
}

#[rstest]
#[case::the_timeout_of_the_dialer("Dialer: {Timeout: 5s}", "Dialer.Timeout")]
#[case::the_timeout_of_the_dialer_small_first_letters("dialer: {timeout: 5s}", "dialer.timeout")]
fn a_nested_option_with_a_setting_of_its_own_is_refused(#[case] block: &str, #[case] path: &str) {
    let told = refusal(block);
    let want = format!("connections.v.client.{path}: use timeouts.connect");
    assert_eq!(
        told.as_ref().map(|told| told.ends_with(&want)),
        Some(true),
        "{told:?}"
    );
}

#[rstest]
#[case::a_password(
    "Password",
    "a secret is never written inline: use password (a secret reference)"
)]
#[case::with_a_small_first_letter(
    "password",
    "a secret is never written inline: use password (a secret reference)"
)]
#[case::a_user_name("Username", "use username")]
#[case::the_tls_settings("tlsConfig", "use tls")]
#[case::the_write_timeout("ConnWriteTimeout", "use timeouts.io")]
fn an_option_with_a_setting_of_its_own_is_refused(#[case] option: &str, #[case] want: &str) {
    let marker = marker();
    let told = refusal(&format!("{option}: '{marker}'"));
    let want = format!("connections.v.client.{option}: {want}");
    assert_eq!(
        told.as_ref()
            .map(|told| (told.ends_with(&want), told.contains(&marker))),
        Some((true, false)),
        "{told:?}"
    );
}

/// `want` is the end of the refusal; `None` for a block that loads.
#[rstest]
#[case::a_misspelt_option(
    "maxFlushDeley: 'MARKER'",
    Some(
        "client.maxFlushDeley: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, azFromInfo",
    )
)]
#[case::a_misspelt_option_of_the_dialer(
    "Dialer: {KeepAlve: 'MARKER'}",
    Some(
        "client.Dialer.KeepAlve: unknown key; the nearest names are keepAlive, resolver, keepAliveConfig",
    )
)]
#[case::a_misspelt_option_of_the_resolver(
    "dialer: {resolver: {preferGoo: 'MARKER'}}",
    Some(
        "client.dialer.resolver.preferGoo: unknown key; the nearest names are preferGo, strictErrors",
    )
)]
#[case::an_option_of_the_resolver_that_yaml_cannot_carry(
    "Dialer: {Resolver: {Dial: 'MARKER'}}",
    Some("client.Dialer.Resolver.Dial: cannot be set from YAML (func)")
)]
#[case::a_value_written_into_the_name(
    "maxFlushDelay:MARKER",
    Some(
        "client.maxFlushDelay: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, clusterOption",
    )
)]
#[case::an_option_that_yaml_cannot_carry(
    "dialFn: 'MARKER'",
    Some("client.dialFn: cannot be set from YAML (func)")
)]
#[case::options_that_valkey_go_has_under_both_spellings(
    "MaxFlushDelay: 1ms, clientName: a, dialer: {KeepAlive: 5s, keepAliveConfig: {Idle: 5s}, resolver: {PreferGo: true, strictErrors: true}}",
    None
)]
fn an_unknown_key_of_the_client_block_is_refused(#[case] block: &str, #[case] want: Option<&str>) {
    let marker = marker();
    let told = refusal(&block.replace("MARKER", &marker));
    match want {
        Some(want) => assert_eq!(
            told.as_ref().map(|told| (
                told.ends_with(&format!("connections.v.{want}")),
                told.contains(&marker)
            )),
            Some((true, false)),
            "{told:?}"
        ),
        None => assert_eq!(told, None),
    }
}
