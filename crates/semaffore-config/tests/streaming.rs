//! `server.streams`, `server.inProcessEvaluation` and `server.collector`: values, error
//! paths and texts (semaphore `server_settings_test.go`, `stream_origins_test.go`, `inprocess_test.go`).

#![cfg(test)]

use rstest::rstest;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{Bootstrap, ConfigError};

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";

const UNKNOWN_STREAMS: &str = "yaml: server.streams.maxConnection: unknown key: \"maxConnection\"";
const UNKNOWN_BOUND: &str =
    "yaml: server.inProcessEvaluation.maxInlinedSegmentSize.count: unknown key: \"count\"";

/// An origin with a user name and a password.
const ORIGIN_WITH_CREDENTIALS: &str = "aHR0cHM6Ly91c2VyOnB3QGEuZXhhbXBsZS5jb20=";

fn read(server: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!("{HEAD}{server}\n"))
}

/// Each refusal as `path: reason`; a reading error as `yaml`.
fn refusals(server: &str) -> Vec<String> {
    fn lines(err: &ConfigError, out: &mut Vec<String>) {
        match err {
            ConfigError::Many(all) => all.iter().for_each(|e| lines(e, out)),
            ConfigError::Invalid { path, reason } => out.push(format!("{path}: {reason}")),
            // without the place in the file, which semaphore words in its own way
            ConfigError::Yaml(yaml) => {
                let text = yaml.to_string();
                let text = text
                    .split_once(" at line ")
                    .map_or(&*text, |(text, _)| text);
                out.push(format!("yaml: {text}"));
            }
            ConfigError::NotSupported { .. }
            | ConfigError::Read(_)
            | ConfigError::SetFileKeys { .. } => out.push(err.to_string()),
        }
    }
    let mut out = Vec::new();
    if let Err(err) = read(server) {
        lines(&err, &mut out);
    }
    out
}

const WINDOW: &str = "server.streams.reconnectMin: expected at most server.streams.reconnectMax";
const URL: &str = "server.streams.sse.publicUrl";

#[rstest]
#[case::cap("  streams: {sse: {enabled: true}, maxConnections: -1}", vec!["server.streams.maxConnections: expected zero (no cap) or more".to_owned()])]
#[case::per_key("  streams: {sse: {enabled: true}, maxConnectionsPerKey: -1}", vec!["server.streams.maxConnectionsPerKey: expected zero (no limit) or more".to_owned()])]
#[case::anonymous("  streams: {sse: {enabled: true}, maxAnonymousConnections: -1}", vec!["server.streams.maxAnonymousConnections: expected zero (no limit) or more".to_owned()])]
#[case::window("  streams: {sse: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}", vec![WINDOW.to_owned()])]
#[case::over_the_default_end("  streams: {sse: {enabled: true}, reconnectMin: 20s}", vec![WINDOW.to_owned()])]
#[case::one_stream_off("  streams: {sse: {enabled: false}, websocket: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}", vec![WINDOW.to_owned()])]
#[case::both_off("  streams: {sse: {enabled: false}, websocket: {enabled: false}, reconnectMin: 20s, reconnectMax: 5s, maxConnections: -1, allowedOrigins: [x]}", vec![])]
#[case::end_too_long("  streams: {sse: {enabled: true}, reconnectMax: 11m}", vec!["server.streams.reconnectMax: expected at most 10m0s".to_owned()])]
#[case::no_hint("  streams: {sse: {enabled: true}, reconnectMax: 0s}", vec![])]
#[case::unknown_key("  streams: {sse: {enabled: true}, maxConnection: 5}", vec![UNKNOWN_STREAMS.to_owned()])]
#[case::cap_as_text("  streams: {sse: {enabled: true}, maxConnections: \"5\"}", vec![r"yaml: server.streams.maxConnections: expected an integer".to_owned()])]
#[case::sse_as_text("  streams: {sse: {enabled: yes}}", vec![r"yaml: server.streams.sse.enabled: expected a boolean".to_owned()])]
#[case::scheme("  streams: {sse: {enabled: true, publicUrl: \"ftp://f.example.com\"}}", vec![format!("{URL}: expected an http or https URL")])]
#[case::query("  streams: {sse: {enabled: true, publicUrl: \"https://f.example.com/?a=b\"}}", vec![format!("{URL}: a query or a fragment is not allowed")])]
#[case::sse_off("  streams: {sse: {enabled: false, publicUrl: \"https://f.example.com\"}}", vec![format!(
                "{URL}: must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl"
            )])]
#[case::delay("  streams: {sse: {inactivityDelaySec: -1}}", vec!["server.streams.sse.inactivityDelaySec: expected zero or more seconds".to_owned()])]
fn a_bad_stream_value_is_refused_with_the_path_and_text_of_semaphore(
    #[case] server: &str,
    #[case] want: Vec<String>,
) {
    assert_eq!(refusals(server), want);
}

const FLAG: &str = "server.inProcessEvaluation.maxInlinedFlagBytes: expected a size from one byte up to 4MiB, such as \"256KiB\"";
const SET: &str = "server.inProcessEvaluation.maxInlinedFlagSetBytes: expected a size from one byte up to 64MiB, such as \"8MiB\"";
const IDS: &str =
    "server.inProcessEvaluation.maxInlinedSegmentSize.ids: expected a number from 1 up to 10000";
const BYTES: &str = "server.inProcessEvaluation.maxInlinedSegmentSize.bytes: expected a size from one byte (room for one id) up to 1MiB, such as \"64KiB\"";
const KIND: &str = "server.inProcessEvaluation: expected a boolean or an object";

#[rstest]
#[case::events("  collector: {maxEvents: -1}", vec!["server.collector.maxEvents: expected zero (the default) or more".to_owned()])]
#[case::events_as_text("  collector: {maxEvents: lots}", vec![r"yaml: server.collector.maxEvents: expected an integer".to_owned()])]
#[case::body_as_number("  collector: {maxBodySize: 100}", vec![r#"yaml: server.collector.maxBodySize: invalid size: write it as a string such as "64KiB""#.to_owned()])]
#[case::string("  inProcessEvaluation: yes please", vec![KIND.to_owned()])]
#[case::number("  inProcessEvaluation: 1", vec![KIND.to_owned()])]
#[case::sequence("  inProcessEvaluation: [true]", vec!["server.inProcessEvaluation: expected struct".to_owned()])]
#[case::ids_low("  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0}}", vec![IDS.to_owned()])]
#[case::ids_high("  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 10001}}", vec![IDS.to_owned()])]
#[case::bytes_high("  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 2MiB}}", vec![BYTES.to_owned()])]
#[case::bytes_zero("  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 0B}}", vec![BYTES.to_owned()])]
#[case::flag_bytes("  inProcessEvaluation: {maxInlinedFlagBytes: 5MiB}", vec![FLAG.to_owned()])]
#[case::set_bytes("  inProcessEvaluation: {maxInlinedFlagSetBytes: 65MiB}", vec![SET.to_owned()])]
#[case::set_bytes_as_number("  inProcessEvaluation: {maxInlinedFlagSetBytes: 100}", vec![r#"yaml: server.inProcessEvaluation.maxInlinedFlagSetBytes: invalid size: write it as a string such as "64KiB""#.to_owned()])]
#[case::unknown_bound("  inProcessEvaluation: {maxInlinedSegmentSize: {count: 5}}", vec![UNKNOWN_BOUND.to_owned()])]
fn a_bad_collector_or_in_process_value_is_refused_with_the_path_and_text_of_semaphore(
    #[case] server: &str,
    #[case] want: Vec<String>,
) {
    assert_eq!(refusals(server), want);
}

const BOOL: &str = "expected a boolean";
const STRING: &str = "expected a string";
const LIST: &str = "invalid YAML: expected a list";
const MAPPING: &str = "invalid YAML: expected a mapping";
const TEXT: &str = "invalid duration: write it as a string such as \"10s\"";
const DELAY: &str = "invalid duration: expected a duration such as \"10s\" (\"0s\" for none)";
const UNTEXT: &str = "invalid size: write it as a string such as \"64KiB\"";
const SIZE: &str =
    "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte";

/// The words of semaphore for a value that does not read, as its loader tells them.
#[rstest]
#[case::sse_enabled_as_a_number("streams: {sse: {enabled: 1}}", "server.streams.sse.enabled", BOOL)]
#[case::sse_enabled_as_text(
    "streams: {sse: {enabled: \"true\"}}",
    "server.streams.sse.enabled",
    BOOL
)]
#[case::websocket_enabled_as_a_list(
    "streams: {websocket: {enabled: [1]}}",
    "server.streams.websocket.enabled",
    BOOL
)]
#[case::in_process_enabled_as_a_number(
    "inProcessEvaluation: {enabled: 1}",
    "server.inProcessEvaluation.enabled",
    BOOL
)]
#[case::reconnect_min_as_a_number(
    "streams: {reconnectMin: 5}",
    "server.streams.reconnectMin",
    TEXT
)]
#[case::reconnect_max_as_a_list(
    "streams: {reconnectMax: [1]}",
    "server.streams.reconnectMax",
    TEXT
)]
#[case::reconnect_min_no_duration(
    "streams: {reconnectMin: abc}",
    "server.streams.reconnectMin",
    DELAY
)]
#[case::reconnect_max_negative(
    "streams: {reconnectMax: -1s}",
    "server.streams.reconnectMax",
    DELAY
)]
#[case::body_size_as_a_bool(
    "collector: {maxBodySize: true}",
    "server.collector.maxBodySize",
    UNTEXT
)]
#[case::body_size_no_size("collector: {maxBodySize: abc}", "server.collector.maxBodySize", SIZE)]
#[case::body_size_a_fraction_of_a_byte(
    "collector: {maxBodySize: \"0.5B\"}",
    "server.collector.maxBodySize",
    SIZE
)]
#[case::segment_bytes_no_size(
    "inProcessEvaluation: {maxInlinedSegmentSize: {bytes: x}}",
    "server.inProcessEvaluation.maxInlinedSegmentSize.bytes",
    SIZE
)]
#[case::public_url_as_a_number(
    "streams: {sse: {publicUrl: 1}}",
    "server.streams.sse.publicUrl",
    STRING
)]
#[case::an_origin_as_a_number(
    "streams: {allowedOrigins: [1]}",
    "server.streams.allowedOrigins[0]",
    STRING
)]
#[case::origins_as_text("streams: {allowedOrigins: a}", "server.streams.allowedOrigins", LIST)]
#[case::streams_as_a_number("streams: 3", "server.streams", MAPPING)]
#[case::collector_as_a_number("collector: 3", "server.collector", MAPPING)]
#[case::segment_size_as_a_number(
    "inProcessEvaluation: {maxInlinedSegmentSize: 3}",
    "server.inProcessEvaluation.maxInlinedSegmentSize",
    MAPPING
)]
fn a_value_that_does_not_read_is_told_in_the_words_of_semaphore(
    #[case] server: &str,
    #[case] path: &str,
    #[case] reason: &str,
) {
    let want = vec![format!("yaml: {path}: {reason}")];
    assert_eq!(refusals(&format!("  {server}")), want);
}

/// A size that is not applied here is refused where semaphore refuses it.
#[rstest]
#[case::no_size("banana", SIZE)]
#[case::a_number("100", UNTEXT)]
#[case::a_negative_number("-1", UNTEXT)]
#[case::a_negative_size("-1MiB", SIZE)]
#[case::a_fraction_of_a_byte("\"0.5B\"", SIZE)]
#[case::petabytes("1PiB", SIZE)]
#[case::past_the_range("9000000TiB", SIZE)]
fn the_size_in_flight_that_is_not_applied_is_still_checked(
    #[case] value: &str,
    #[case] reason: &str,
) {
    let server = format!("  collector: {{maxInFlightSize: {value}}}");
    let want = vec![format!("yaml: server.collector.maxInFlightSize: {reason}")];
    assert_eq!(refusals(&server), want);
}

const TWICE: &str = "duplicate name: key written twice";

/// The walker of semaphore tells every fault of the file at once, in the order of the file.
#[rstest]
#[case::two_bad_values("  streams: {sse: {enabled: 1}, maxConnections: a}", vec![
                "server.streams.sse.enabled: expected a boolean".to_owned(),
                "server.streams.maxConnections: expected an integer".to_owned(),
            ])]
#[case::blocks_in_the_order_of_the_file_lists_by_entry("  collector: {banana: 1}\n  streams:\n    allowedOrigins: [1, ~]\n    zzq: 2\n  inProcessEvaluation: yes please", vec![
                "server.collector.banana: unknown key: \"banana\"".to_owned(),
                "server.streams.allowedOrigins[0]: expected a string".to_owned(),
                "server.streams.allowedOrigins[1]: required value missing: empty list entry"
                    .to_owned(),
                "server.streams.zzq: unknown key: \"zzq\"".to_owned(),
                "server.inProcessEvaluation: expected a boolean or an object".to_owned(),
            ])]
#[case::a_merge_key_and_a_key_that_is_no_string("  streams: {<<: 1, 1: 2}", vec![
                "server.streams.<<: unknown key: \"<<\"".to_owned(),
                "server.streams.1: unknown key: \"1\"".to_owned(),
            ])]
#[case::a_key_that_is_no_scalar("  streams: {sse: {enabled: true}, ? [a] : 1}", vec!["server.streams.: unknown key: \"\"".to_owned()])]
#[case::keys_that_are_no_scalars_with_another_fault("  streams: {sse: {enabled: 1}, ? {a: b} : 1, ? [c] : 2}", vec![
                "server.streams.sse.enabled: expected a boolean".to_owned(),
                "server.streams.: unknown key: \"\"".to_owned(),
                format!("server.streams.: {TWICE}"),
            ])]
#[case::a_list_for_the_block_with_two_shapes("  inProcessEvaluation: []", vec!["server.inProcessEvaluation: expected struct".to_owned()])]
#[case::a_key_written_twice("  streams: {sse: {enabled: true}, sse: {enabled: false}}", vec![format!("server.streams.sse: {TWICE}")])]
#[case::a_block_and_a_bound_written_twice("  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 1, ids: 2}}\n  inProcessEvaluation: true", vec![
                format!("server.inProcessEvaluation.maxInlinedSegmentSize.ids: {TWICE}"),
                format!("server.inProcessEvaluation: {TWICE}"),
            ])]
fn every_value_that_does_not_read_is_told_at_once(#[case] server: &str, #[case] want: Vec<String>) {
    let got: Vec<String> = refusals(server)
        .iter()
        .map(|line| line.trim_start_matches("yaml: ").to_owned())
        .collect();
    assert_eq!(got, want);
}

const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";

fn refused(what: &str) -> Vec<String> {
    vec![format!("server.streams.allowedOrigins: entry {what}")]
}

fn refused_at_1(origin: &str, reason: &str) -> Vec<String> {
    refused(&format!("1 {origin:?}: {reason}{FORM}"))
}

fn decoded(text: &str) -> String {
    String::from_utf8(STANDARD.decode(text).expect("base64")).expect("utf-8")
}

#[rstest]
#[case::a_star("\"*\"".to_owned(), Vec::new())]
#[case::several_origins(
    "\"HTTPS://App.Example.com:8443\", \"http://[::1]:8080\", \"http://localhost\"".to_owned(),
    Vec::new()
)]
// quoted as Go's `%q` quotes it
#[case::a_control_character(
    "\"http://a\\x01\\u00a0b\"".to_owned(),
    refused(&format!(r#"1 "http://a\x01\u00a0b": {FORM}"#))
)]
#[case::a_trailing_slash(format!("{:?}", "https://a.example.com/"), refused_at_1("https://a.example.com/", "no trailing slash: "))]
#[case::a_path(format!("{:?}", "https://a.example.com/app"), refused_at_1("https://a.example.com/app", "no path, query or fragment: "))]
#[case::a_query(format!("{:?}", "https://a.example.com?x=1"), refused_at_1("https://a.example.com?x=1", "no path, query or fragment: "))]
#[case::a_fragment(format!("{:?}", "https://a.example.com#top"), refused_at_1("https://a.example.com#top", "no path, query or fragment: "))]
#[case::no_scheme(format!("{:?}", "a.example.com"), refused_at_1("a.example.com", ""))]
#[case::another_scheme(format!("{:?}", "ftp://a.example.com"), refused_at_1("ftp://a.example.com", ""))]
#[case::no_host(format!("{:?}", "https://"), refused_at_1("https://", ""))]
#[case::a_port_alone(format!("{:?}", "https://:80"), refused_at_1("https://:80", ""))]
#[case::a_port_that_is_no_number(format!("{:?}", "https://a.example.com:http"), refused_at_1("https://a.example.com:http", ""))]
#[case::two_ports(format!("{:?}", "https://a:80:90"), refused_at_1("https://a:80:90", ""))]
#[case::a_bar_in_the_host(format!("{:?}", "https://a|b"), refused_at_1("https://a|b", ""))]
#[case::no_address_in_brackets(format!("{:?}", "https://[zz]"), refused_at_1("https://[zz]", ""))]
#[case::an_empty_text(format!("{:?}", ""), refused_at_1("", ""))]
#[case::a_wildcard_host(format!("{:?}", "*.example.com"), refused_at_1("*.example.com", ""))]
#[case::the_place_of_the_bad_entry(
    "\"https://ok.example.com\", \"nope\"".to_owned(),
    refused(&format!("2 \"nope\": {FORM}"))
)]
#[case::credentials_are_not_echoed(
    format!("{:?}", decoded(ORIGIN_WITH_CREDENTIALS)),
    refused(&format!("1 (not shown): {FORM}"))
)]
fn an_allowed_origin_is_an_origin_as_a_browser_sends_it(
    #[case] text: String,
    #[case] want: Vec<String>,
) {
    let got = refusals(&format!(
        "  streams: {{sse: {{enabled: true}}, allowedOrigins: [{text}]}}"
    ));
    assert_eq!(got, want);
}

#[derive(Debug, PartialEq)]
struct Limits {
    on: (bool, bool),
    streams: [Option<u64>; 3],
    window: (Duration, Duration),
    in_process: (bool, [u64; 4]),
    collector: (u64, u64),
}

fn limits(server: &str) -> Result<Limits, ConfigError> {
    let server = read(server)?.server;
    let (streams, inlined) = (server.streams, server.in_process_evaluation);
    Ok(Limits {
        on: (streams.sse_on(), streams.websocket_on()),
        streams: [
            streams.max_connections(),
            streams.max_connections_per_key(),
            streams.max_anonymous_connections(),
        ],
        window: (streams.reconnect_min(), streams.reconnect_max()),
        in_process: (
            inlined.enabled(),
            [
                inlined.max_inlined_segment_ids(),
                inlined.max_inlined_segment_bytes(),
                inlined.max_inlined_flag_bytes(),
                inlined.max_inlined_flag_set_bytes(),
            ],
        ),
        collector: (
            server.collector.max_body_size(),
            server.collector.max_events(),
        ),
    })
}

const fn defaults() -> Limits {
    Limits {
        on: (false, false),
        streams: [Some(10_000), Some(5_000), Some(2_500)],
        window: (Duration::from_secs(1), Duration::from_secs(15)),
        in_process: (false, [1000, 65_536, 262_144, 8_388_608]),
        collector: (16_777_216, 20_000),
    }
}

fn shares(streams: [Option<u64>; 3]) -> Limits {
    Limits {
        streams,
        ..defaults()
    }
}

#[rstest]
#[case::nothing("  hideBanner: false", defaults())]
#[case::null_blocks("  streams:\n  collector:\n  inProcessEvaluation:", defaults())]
#[case::zero_is_the_default_of_the_collector(
    "  collector: {maxBodySize: 0B, maxEvents: 0, maxInFlightSize: 0B}",
    defaults()
)]
#[case::no_cap_no_share("  streams: {maxConnections: 0}", shares([None, None, None]))]
#[case::a_share_is_at_least_one("  streams: {maxConnections: 1}", shares([Some(1), Some(1), Some(1)]))]
#[case::given_shares("  streams: {maxConnections: 500, maxConnectionsPerKey: 0, maxAnonymousConnections: 7}", shares([Some(500), None, Some(7)]))]
#[case::in_process_true("  inProcessEvaluation: true", Limits {
                in_process: (true, [1000, 65_536, 262_144, 8_388_608]),
                ..defaults()
            })]
#[case::an_object("  inProcessEvaluation: {enabled: true, maxInlinedSegmentSize: {ids: 5, bytes: 1KiB}, maxInlinedFlagBytes: 4MiB, maxInlinedFlagSetBytes: 64MiB}", Limits {
                in_process: (true, [5, 1024, 4_194_304, 67_108_864]),
                ..defaults()
            })]
#[case::all_given("  streams: {websocket: {enabled: true}, reconnectMin: 2s, reconnectMax: 30s}\n  collector: {maxBodySize: 32MiB, maxEvents: 5, maxInFlightSize: 1.5GiB}", Limits {
                on: (false, true),
                window: (Duration::from_secs(2), Duration::from_secs(30)),
                collector: (33_554_432, 5),
                ..defaults()
            })]
fn the_defaults_and_the_given_values(#[case] server: &str, #[case] want: Limits) {
    assert_eq!(limits(server).unwrap(), want);
}

#[test]
fn the_keys_of_the_streams_are_applied() {
    let file = read("  streams: {sse: {enabled: true, publicUrl: \"https://f.example.com\", inactivityDelaySec: 3}, websocket: {enabled: true}}\n  collector: {maxEvents: 5}\n  inProcessEvaluation: true")
        .expect("a good file");
    // both streams and the advertisement are served
    let keys: Vec<String> = file.ignored.iter().map(ToString::to_string).collect();
    assert_eq!(keys, Vec::<String>::new());
    let streams = file.server.streams;
    assert_eq!(
        (streams.public_url(), streams.inactivity_delay_sec()),
        (Some("https://f.example.com/"), Some(3))
    );
}

/// semaphore `bytesize.go`: a size written as non-zero that is no whole byte is refused, not taken as the default.
#[rstest]
#[case::max_body_size_in_kib("  collector: {maxBodySize: 0.0001KiB}")]
#[case::max_body_size_in_mib("  collector: {maxBodySize: 0.0000001MiB}")]
#[case::max_inlined_flag_bytes("  inProcessEvaluation: {maxInlinedFlagBytes: 0.0001KiB}")]
fn a_size_below_one_byte_is_refused(#[case] server: &str) {
    let got = read(server).err().map(|err| err.to_string());
    assert!(
        got.as_deref()
            .is_some_and(|text| text.contains("invalid size: the size is below one byte")),
        "{got:?}"
    );
}

/// `http://a\<user>:<password>@h`: the library ends the host at the backslash, so the password would be part of the path.
const BACKSLASH_CREDENTIALS: &str = "aHR0cDovL2FcdXNlcjpwd0Bo";

fn quoted_backslash_url() -> String {
    let url = String::from_utf8(STANDARD.decode(BACKSLASH_CREDENTIALS).unwrap()).unwrap();
    format!("'{url}'")
}

// review of pull request 288: a user written `DOMAIN\name` must not slip past the credentials rule
#[test]
fn a_url_with_a_backslash_that_the_library_reads_as_a_slash_is_refused_in_every_setting() {
    let url = quoted_backslash_url();
    let server = format!("  streams: {{sse: {{enabled: true, publicUrl: {url}}}}}");
    assert_eq!(
        refusals(&server),
        ["server.streams.sse.publicUrl: expected an http or https URL"]
    );
    let server = format!("  streams: {{sse: {{enabled: true}}, allowedOrigins: [{url}]}}");
    assert_eq!(refusals(&server).len(), 1, "allowedOrigins");
}

#[rstest]
#[case::the_endpoint("connections.s.endpoint", "endpoint: URL")]
#[case::the_sts_endpoint(
    "connections.s.credentials.stsEndpoint",
    "credentials: {type: assumeRole, roleArn: a, stsEndpoint: URL}"
)]
fn a_connection_url_with_a_backslash_is_refused(#[case] path: &str, #[case] settings: &str) {
    let settings = settings.replace("URL", &quoted_backslash_url());
    let file = format!(
        "version: 2\nflags:\n  sources:\n    - {{connection: s, key: f.json}}\nconnections:\n  s: {{type: s3, bucket: b, region: r, {settings}}}\n"
    );
    let got = semaffore_testhelpers::bootstrap(&file)
        .err()
        .map(|err| err.to_string());
    assert_eq!(got, Some(format!("{path}: expected an http or https URL")));
}

// what was judged is what is used: every setting holds the library's serialisation, never the text of the file
#[test]
fn a_url_setting_holds_what_the_url_library_read() {
    let file = "version: 2\nconnections:\n  c: {type: file, path: flags}\n  s:\n    type: s3\n    bucket: b\n    region: r\n    \
        endpoint: |\n      HTTP://Minio.Local:80\n    credentials:\n      type: assumeRole\n      roleArn: a\n      \
        stsEndpoint: \" https:/Sts.Local \"\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n  \
        streams:\n    sse:\n      enabled: true\n      publicUrl: |\n        HTTPS://Flags.Example.com:443/base\n    \
        allowedOrigins: [\"*\", \"HTTPS://App.Example.com:443\"]\n";
    let file = semaffore_testhelpers::bootstrap(file).expect("a good file");
    let Some(semaffore_config::Connection::S3(s3)) = file.connections.get("s") else {
        panic!("no S3 connection");
    };
    let sts = s3
        .credentials
        .as_ref()
        .and_then(|c| c.sts_endpoint.as_deref());
    assert_eq!(
        (
            s3.endpoint.as_deref(),
            sts,
            file.server.streams.public_url(),
        ),
        (
            Some("http://minio.local/"),
            Some("https://sts.local/"),
            Some("https://flags.example.com/base"),
        )
    );
    assert_eq!(
        file.server.streams.allowed_origins(),
        ["*", "https://app.example.com"]
    );
}

#[rstest]
#[case::sse_enabled(
    "  streams: {sse: {enabled: 2030-01-01}}",
    "server.streams.sse.enabled: expected a boolean"
)]
#[case::reconnect_min(
    "  streams: {reconnectMin: 2030-01-01}",
    "server.streams.reconnectMin: invalid duration: write it as a string such as \"10s\""
)]
#[case::max_body_size(
    "  collector: {maxBodySize: 2030-01-01}",
    "server.collector.maxBodySize: invalid size: write it as a string such as \"64KiB\""
)]
fn an_unquoted_date_is_told_as_the_wrong_value_of_its_key(
    #[case] server: &str,
    #[case] want: &str,
) {
    let got: Vec<String> = refusals(server)
        .iter()
        .map(|line| line.trim_start_matches("yaml: ").to_owned())
        .collect();
    assert_eq!(got, [want]);
}

const BAD: &str = "server.streams.sse.publicUrl: expected an http or https URL";
const QUERY: &str = "server.streams.sse.publicUrl: a query or a fragment is not allowed";

/// A URL is one that the `url` library takes; the rules after it (scheme, no user part) are of the settings.
#[rstest]
#[case::an_open_bracket("http://[::1", Some(BAD))]
#[case::no_address_in_brackets("http://[x]", Some(BAD))]
#[case::a_percent_host("http://%zz", Some(BAD))]
#[case::a_percent_path("http://h/%zz", None)]
#[case::a_port_alone("https://:80", Some(BAD))]
#[case::no_host("https://", Some(BAD))]
#[case::another_scheme("ftp://h", Some(BAD))]
#[case::no_scheme("localhost:9000", Some(BAD))]
#[case::a_space_in_the_host("http://h a", Some(BAD))]
#[case::a_bare_ipv6_address("http://::1:9000", Some(BAD))]
#[case::a_zone_id("http://[fe80::1%25en0]:80", Some(BAD))]
#[case::braces_in_the_host("http://{host}:9000", None)]
#[case::upper_case_and_a_port("HTTPS://Flags.Example.com:443/base/", None)]
#[case::an_ipv6_address_and_a_path("http://[fd00::1]:9000/path", None)]
#[case::a_query("http://h?a=b", Some(QUERY))]
#[case::an_empty_fragment("http://h#", Some(QUERY))]
fn a_base_url_is_judged_by_the_url_library(#[case] url: &str, #[case] want: Option<&str>) {
    let server = format!("  streams: {{sse: {{enabled: true, publicUrl: \"{url}\"}}}}");
    let want: Vec<String> = want.map(str::to_owned).into_iter().collect();
    assert_eq!(refusals(&server), want);
}

// the typed reading takes a mapping tagged null as unset, so the reading of the blocks does too
#[rstest]
#[case::the_streams_block("  streams: !!null {banana: 1}")]
#[case::the_segment_size_block(
    "  inProcessEvaluation: {maxInlinedSegmentSize: !!null {banana: 1}}"
)]
#[case::the_collector_block("  collector: !!null {banana: 1}")]
fn a_mapping_tagged_null_is_unset_in_every_block(#[case] server: &str) {
    assert_eq!(refusals(server), Vec::<String>::new());
}

#[test]
fn a_server_block_tagged_null_is_unset() {
    let file = format!(
        "{}server: !!null {{streams: {{banana: 1}}}}\n",
        HEAD.trim_end_matches("server:\n")
    );
    let got = semaffore_testhelpers::bootstrap(&file)
        .err()
        .map(|err| err.to_string());
    assert_eq!(got, None);
}

#[test]
fn a_list_for_in_process_evaluation_is_told_with_the_faults_after_it() {
    let got = refusals("  inProcessEvaluation: [~]\n  collector: {maxEvents: nope}");
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0], "server.inProcessEvaluation: expected struct");
    assert!(got[1].contains("server.collector.maxEvents"), "{got:?}");
}

/// Semaphore `normalizeOrigin`: the host is compared as written, so it is kept as written and not read as an address.
#[test]
fn an_allowed_origin_is_kept_as_semaphore_writes_it() {
    let file = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    \
        - {connection: c, prefix: flagsets/}\nserver:\n  \
        streams: {allowedOrigins: [\"HTTP://127.1:80\", \"https://[::0001]:443\", \"https://App.Example:8443\"]}\n";
    let file = semaffore_testhelpers::bootstrap(file).expect("a good file");
    assert_eq!(
        file.server.streams.allowed_origins(),
        [
            "http://127.1",
            "https://[::0001]",
            "https://app.example:8443"
        ]
    );
}

/// semaphore `originProblem` cuts the entry at `://` before any URL library reads it, so the forms that a parser
/// would repair are refused.
#[rstest]
#[case::no_slashes("HTTPS:h:443", "")]
#[case::a_leading_space(" https://h", "")]
#[case::one_slash("https:/h", "")]
#[case::a_trailing_space("https://h ", "")]
#[case::a_dot_path("https://h/.", "no path, query or fragment: ")]
#[case::an_empty_query("https://h?", "no path, query or fragment: ")]
#[case::an_empty_fragment("https://h#", "no path, query or fragment: ")]
#[case::a_trailing_slash("https://h/", "no trailing slash: ")]
fn an_origin_that_semaphore_refuses_is_refused(#[case] origin: &str, #[case] problem: &str) {
    let file = format!(
        "version: 2\nflags: {{sources: [{{connection: f, key: a.yaml}}]}}\nconnections: {{f: {{type: file, path: d}}}}\nserver:\n  streams: {{sse: {{enabled: true}}, allowedOrigins: [\"{origin}\"]}}\n"
    );
    let got = semaffore_testhelpers::bootstrap(&file)
        .err()
        .map(|error| error.to_string());
    let want = format!("entry 1 \"{origin}\": {problem}{FORM}");
    assert!(
        got.as_deref().is_some_and(|got| got.contains(&want)),
        "{got:?}"
    );
}
