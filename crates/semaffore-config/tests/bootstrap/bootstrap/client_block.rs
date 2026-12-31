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

/// `want` is the end of the refusal after `connections.v.client.`; `None` for a block that loads. No refusal holds the
/// value written in the block.
#[rstest]
#[case::the_timeout_of_the_dialer(
    "Dialer: {Timeout: 5s}",
    Some("Dialer.Timeout: use timeouts.connect")
)]
#[case::the_timeout_of_the_dialer_small_first_letters(
    "dialer: {timeout: 5s}",
    Some("dialer.timeout: use timeouts.connect")
)]
#[case::a_password(
    "Password: {M}",
    Some("Password: a secret is never written inline: use password (a secret reference)")
)]
#[case::with_a_small_first_letter(
    "password: {M}",
    Some("password: a secret is never written inline: use password (a secret reference)")
)]
#[case::a_user_name("Username: '{M}'", Some("Username: use username"))]
#[case::the_tls_settings("tlsConfig: '{M}'", Some("tlsConfig: use tls"))]
#[case::the_write_timeout("ConnWriteTimeout: '{M}'", Some("ConnWriteTimeout: use timeouts.io"))]
#[case::a_misspelt_option(
    "maxFlushDeley: '{M}'",
    Some(
        "<name on line 3 column 50>: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, azFromInfo",
    )
)]
#[case::a_misspelt_option_of_the_dialer(
    "Dialer: {KeepAlve: '{M}'}",
    Some(
        "Dialer.<name on line 3 column 59>: unknown key; the nearest names are keepAlive, resolver, keepAliveConfig",
    )
)]
#[case::a_misspelt_option_of_the_resolver(
    "dialer: {resolver: {preferGoo: '{M}'}}",
    Some(
        "dialer.resolver.<name on line 3 column 70>: unknown key; the nearest names are preferGo, strictErrors",
    )
)]
#[case::an_option_of_the_resolver_that_yaml_cannot_carry(
    "Dialer: {Resolver: {Dial: '{M}'}}",
    Some("Dialer.Resolver.Dial: cannot be set from YAML (func)")
)]
#[case::a_value_written_into_the_name(
    "maxFlushDelay:{M}",
    Some(
        "<name on line 3 column 50>: unknown key; the nearest names are maxFlushDelay, alwaysRESP2, clusterOption",
    )
)]
#[case::an_option_that_yaml_cannot_carry(
    "dialFn: '{M}'",
    Some("dialFn: cannot be set from YAML (func)")
)]
#[case::options_that_valkey_go_has_under_both_spellings(
    "MaxFlushDelay: 1ms, clientName: a, dialer: {KeepAlive: 5s, keepAliveConfig: {Idle: 5s}, resolver: {PreferGo: true, strictErrors: true}}",
    None
)]
fn from_yaml_with_an_option_of_the_client_block_is_taken_or_refused(
    #[case] block: &str,
    #[case] want: Option<&str>,
) {
    let marker = marker();
    let told = refusal(&block.replace("{M}", &marker));
    let want = want.map(|want| (format!("connections.v.client.{want}"), false));
    let got = told.map(|told| {
        let end = told
            .find("connections.v.client.")
            .and_then(|at| told.get(at..))
            .unwrap_or_default();
        (end.to_owned(), told.contains(&marker))
    });
    assert_eq!(got, want);
}
