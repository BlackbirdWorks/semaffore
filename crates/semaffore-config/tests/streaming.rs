//! `server.streams`, `server.inProcessEvaluation` and `server.collector`: values, error
//! paths and texts (semaphore `server_settings_test.go`, `stream_origins_test.go`, `inprocess_test.go`).

#![cfg(test)]

use rstest::rstest;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{Bootstrap, ConfigError};

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";

/// An origin with a user name and a password.
const ENCODED_ORIGIN_WITH_USER: &str = "aHR0cHM6Ly91c2VyOnB3QGEuZXhhbXBsZS5jb20=";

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

const BOOL: &str = "expected a boolean";
const WINDOW: &str = "server.streams.reconnectMin: expected at most server.streams.reconnectMax";
const URL: &str = "server.streams.sse.publicUrl";
const BAD_URL: &str = "server.streams.sse.publicUrl: expected an http or https URL";
const SIZE: &str =
    "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte";
const UNTEXT: &str = "invalid size: write it as a string such as \"64KiB\"";
const DELAY: &str = "invalid duration: expected a duration such as \"10s\" (\"0s\" for none)";
const IDS: &str =
    "server.inProcessEvaluation.maxInlinedSegmentSize.ids: expected a number from 1 up to 10000";
const BYTES: &str = "server.inProcessEvaluation.maxInlinedSegmentSize.bytes: expected a size from one byte (room for one id) up to 1MiB, such as \"64KiB\"";
const KIND: &str = "server.inProcessEvaluation: expected a boolean or an object";
const TWICE: &str = "duplicate name: key written twice";

fn line(path: &str, reason: &str) -> Vec<String> {
    vec![format!("{path}: {reason}")]
}

fn yaml(path: &str, reason: &str) -> Vec<String> {
    vec![format!("yaml: server.{path}: {reason}")]
}

fn lines(all: &[&str]) -> Vec<String> {
    all.iter().map(|&text| text.to_owned()).collect()
}

/// The paths and texts of semaphore; every fault of the file at once, in the order of the file.
#[rstest]
#[case::cap(
    "streams: {sse: {enabled: true}, maxConnections: -1}",
    line("server.streams.maxConnections", "expected zero (no cap) or more")
)]
#[case::per_key(
    "streams: {sse: {enabled: true}, maxConnectionsPerKey: -1}",
    line(
        "server.streams.maxConnectionsPerKey",
        "expected zero (no limit) or more"
    )
)]
#[case::anonymous(
    "streams: {sse: {enabled: true}, maxAnonymousConnections: -1}",
    line(
        "server.streams.maxAnonymousConnections",
        "expected zero (no limit) or more"
    )
)]
#[case::window("streams: {sse: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}", lines(&[WINDOW]))]
#[case::one_stream_off("streams: {sse: {enabled: false}, websocket: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}", lines(&[WINDOW]))]
#[case::both_off("streams: {sse: {enabled: false}, websocket: {enabled: false}, reconnectMin: 20s, reconnectMax: 5s, maxConnections: -1, allowedOrigins: [x]}", vec![])]
#[case::end_too_long(
    "streams: {sse: {enabled: true}, reconnectMax: 11m}",
    line("server.streams.reconnectMax", "expected at most 10m0s")
)]
#[case::no_hint("streams: {sse: {enabled: true}, reconnectMax: 0s}", vec![])]
#[case::delay(
    "streams: {sse: {inactivityDelaySec: -1}}",
    line(
        "server.streams.sse.inactivityDelaySec",
        "expected zero or more seconds"
    )
)]
#[case::unknown_key(
    "streams: {sse: {enabled: true}, maxConnection: 5}",
    yaml(
        "streams.<name on line 8 column 35>",
        "unknown key: \"<name on line 8 column 35>\""
    )
)]
#[case::cap_as_text(
    "streams: {sse: {enabled: true}, maxConnections: \"5\"}",
    yaml("streams.maxConnections", "expected an integer")
)]
#[case::sse_as_text("streams: {sse: {enabled: yes}}", yaml("streams.sse.enabled", BOOL))]
#[case::an_unquoted_date(
    "streams: {sse: {enabled: 2030-01-01}}",
    yaml("streams.sse.enabled", BOOL)
)]
#[case::reconnect_min_as_a_number(
    "streams: {reconnectMin: 5}",
    yaml(
        "streams.reconnectMin",
        "invalid duration: write it as a string such as \"10s\""
    )
)]
#[case::reconnect_min_no_duration(
    "streams: {reconnectMin: abc}",
    yaml("streams.reconnectMin", DELAY)
)]
#[case::reconnect_max_negative("streams: {reconnectMax: -1s}", yaml("streams.reconnectMax", DELAY))]
#[case::public_url_as_a_number(
    "streams: {sse: {publicUrl: 1}}",
    yaml("streams.sse.publicUrl", "expected a string")
)]
#[case::an_origin_as_a_number(
    "streams: {allowedOrigins: [1]}",
    yaml("streams.allowedOrigins[0]", "expected a string")
)]
#[case::origins_as_text(
    "streams: {allowedOrigins: a}",
    yaml("streams.allowedOrigins", "invalid YAML: expected a list")
)]
#[case::streams_as_a_number("streams: 3", yaml("streams", "invalid YAML: expected a mapping"))]
#[case::scheme("streams: {sse: {enabled: true, publicUrl: \"ftp://f.example.com\"}}", lines(&[BAD_URL]))]
#[case::query(
    "streams: {sse: {enabled: true, publicUrl: \"https://f.example.com/?a=b\"}}",
    line(URL, "a query or a fragment is not allowed")
)]
#[case::an_empty_fragment(
    "streams: {sse: {enabled: true, publicUrl: \"http://h#\"}}",
    line(URL, "a query or a fragment is not allowed")
)]
#[case::sse_off(
    "streams: {sse: {enabled: false, publicUrl: \"https://f.example.com\"}}",
    line(
        URL,
        "must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl"
    )
)]
// a URL is one that the `url` library takes
#[case::an_open_bracket("streams: {sse: {enabled: true, publicUrl: \"http://[::1\"}}", lines(&[BAD_URL]))]
#[case::no_scheme("streams: {sse: {enabled: true, publicUrl: \"localhost:9000\"}}", lines(&[BAD_URL]))]
#[case::a_zone_id("streams: {sse: {enabled: true, publicUrl: \"http://[fe80::1%25en0]:80\"}}", lines(&[BAD_URL]))]
#[case::a_percent_path("streams: {sse: {enabled: true, publicUrl: \"http://h/%zz\"}}", vec![])]
#[case::braces_in_the_host("streams: {sse: {enabled: true, publicUrl: \"http://{host}:9000\"}}", vec![])]
#[case::events(
    "collector: {maxEvents: -1}",
    line("server.collector.maxEvents", "expected zero (the default) or more")
)]
#[case::events_as_text(
    "collector: {maxEvents: lots}",
    yaml("collector.maxEvents", "expected an integer")
)]
#[case::body_as_number("collector: {maxBodySize: 100}", yaml("collector.maxBodySize", UNTEXT))]
#[case::body_size_no_size("collector: {maxBodySize: abc}", yaml("collector.maxBodySize", SIZE))]
#[case::in_flight_no_size(
    "collector: {maxInFlightSize: banana}",
    yaml("collector.maxInFlightSize", SIZE)
)]
#[case::in_flight_a_number(
    "collector: {maxInFlightSize: 100}",
    yaml("collector.maxInFlightSize", UNTEXT)
)]
#[case::in_flight_negative(
    "collector: {maxInFlightSize: -1MiB}",
    yaml("collector.maxInFlightSize", SIZE)
)]
#[case::in_flight_past_the_range(
    "collector: {maxInFlightSize: 9000000TiB}",
    yaml("collector.maxInFlightSize", SIZE)
)]
#[case::string("inProcessEvaluation: yes please", lines(&[KIND]))]
#[case::sequence(
    "inProcessEvaluation: [true]",
    line("server.inProcessEvaluation", "expected struct")
)]
#[case::in_process_enabled_as_a_number(
    "inProcessEvaluation: {enabled: 1}",
    yaml("inProcessEvaluation.enabled", BOOL)
)]
#[case::ids_low("inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0}}", lines(&[IDS]))]
#[case::ids_high("inProcessEvaluation: {maxInlinedSegmentSize: {ids: 10001}}", lines(&[IDS]))]
#[case::bytes_high("inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 2MiB}}", lines(&[BYTES]))]
#[case::bytes_zero("inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 0B}}", lines(&[BYTES]))]
#[case::flag_bytes(
    "inProcessEvaluation: {maxInlinedFlagBytes: 5MiB}",
    line(
        "server.inProcessEvaluation.maxInlinedFlagBytes",
        "expected a size from one byte up to 4MiB, such as \"256KiB\""
    )
)]
#[case::set_bytes(
    "inProcessEvaluation: {maxInlinedFlagSetBytes: 65MiB}",
    line(
        "server.inProcessEvaluation.maxInlinedFlagSetBytes",
        "expected a size from one byte up to 64MiB, such as \"8MiB\""
    )
)]
#[case::unknown_bound(
    "inProcessEvaluation: {maxInlinedSegmentSize: {count: 5}}",
    yaml(
        "inProcessEvaluation.maxInlinedSegmentSize.<name on line 8 column 49>",
        "unknown key: \"<name on line 8 column 49>\""
    )
)]
#[case::blocks_in_the_order_of_the_file("collector: {banana: 1}\n  streams:\n    allowedOrigins: [1, ~]\n    zzq: 2\n  inProcessEvaluation: yes please", lines(&[
    "yaml: server.collector.<name on line 8 column 15>: unknown key: \"<name on line 8 column 15>\"",
    "yaml: server.streams.allowedOrigins[0]: expected a string",
    "yaml: server.streams.allowedOrigins[1]: required value missing: empty list entry",
    "yaml: server.streams.<name on line 11 column 5>: unknown key: \"<name on line 11 column 5>\"",
    KIND,
]))]
#[case::a_merge_key_and_a_key_that_is_no_string("streams: {<<: 1, 1: 2}", lines(&[
    "yaml: server.streams.<name on line 8 column 13>: unknown key: \"<name on line 8 column 13>\"",
    "yaml: server.streams.<name on line 8 column 20>: unknown key: \"<name on line 8 column 20>\"",
]))]
#[case::keys_that_are_no_scalars_with_another_fault("streams: {sse: {enabled: 1}, ? {a: b} : 1, ? [c] : 2}", lines(&[
    "yaml: server.streams.sse.enabled: expected a boolean",
    "yaml: server.streams.<name on line 8 column 34>: unknown key: \"<name on line 8 column 34>\"",
    &format!("yaml: server.streams.<name on line 8 column 48>: {TWICE}"),
]))]
#[case::a_block_and_a_bound_written_twice("inProcessEvaluation: {maxInlinedSegmentSize: {ids: 1, ids: 2}}\n  inProcessEvaluation: true", lines(&[
    &format!("yaml: server.inProcessEvaluation.maxInlinedSegmentSize.ids: {TWICE}"),
    &format!("yaml: server.inProcessEvaluation: {TWICE}"),
]))]
#[case::a_list_for_in_process_and_a_fault_after_it("inProcessEvaluation: [~]\n  collector: {maxEvents: nope}", lines(&[
    "server.inProcessEvaluation: expected struct",
    "yaml: server.collector.maxEvents: expected an integer",
]))]
#[case::over_the_default_end("streams: {sse: {enabled: true}, reconnectMin: 20s}", lines(&[WINDOW]))]
#[case::reconnect_min_as_an_unquoted_date(
    "streams: {reconnectMin: 2030-01-01}",
    yaml(
        "streams.reconnectMin",
        "invalid duration: write it as a string such as \"10s\""
    )
)]
#[case::max_body_size_as_an_unquoted_date(
    "collector: {maxBodySize: 2030-01-01}",
    yaml("collector.maxBodySize", UNTEXT)
)]
#[case::sse_enabled_as_a_number("streams: {sse: {enabled: 1}}", yaml("streams.sse.enabled", BOOL))]
#[case::sse_enabled_as_text(
    "streams: {sse: {enabled: \"true\"}}",
    yaml("streams.sse.enabled", BOOL)
)]
#[case::websocket_enabled_as_a_list(
    "streams: {websocket: {enabled: [1]}}",
    yaml("streams.websocket.enabled", BOOL)
)]
#[case::reconnect_max_as_a_list(
    "streams: {reconnectMax: [1]}",
    yaml(
        "streams.reconnectMax",
        "invalid duration: write it as a string such as \"10s\""
    )
)]
#[case::body_size_as_a_bool(
    "collector: {maxBodySize: true}",
    yaml("collector.maxBodySize", UNTEXT)
)]
#[case::body_size_a_fraction_of_a_byte(
    "collector: {maxBodySize: \"0.5B\"}",
    yaml("collector.maxBodySize", SIZE)
)]
#[case::segment_bytes_no_size(
    "inProcessEvaluation: {maxInlinedSegmentSize: {bytes: x}}",
    yaml("inProcessEvaluation.maxInlinedSegmentSize.bytes", SIZE)
)]
#[case::collector_as_a_number(
    "collector: 3",
    yaml("collector", "invalid YAML: expected a mapping")
)]
#[case::segment_size_as_a_number(
    "inProcessEvaluation: {maxInlinedSegmentSize: 3}",
    yaml(
        "inProcessEvaluation.maxInlinedSegmentSize",
        "invalid YAML: expected a mapping"
    )
)]
#[case::number("inProcessEvaluation: 1", lines(&[KIND]))]
#[case::set_bytes_as_number(
    "inProcessEvaluation: {maxInlinedFlagSetBytes: 100}",
    yaml("inProcessEvaluation.maxInlinedFlagSetBytes", UNTEXT)
)]
#[case::in_flight_negative_number(
    "collector: {maxInFlightSize: -1}",
    yaml("collector.maxInFlightSize", UNTEXT)
)]
#[case::in_flight_a_fraction_of_a_byte(
    "collector: {maxInFlightSize: \"0.5B\"}",
    yaml("collector.maxInFlightSize", SIZE)
)]
#[case::in_flight_petabytes(
    "collector: {maxInFlightSize: 1PiB}",
    yaml("collector.maxInFlightSize", SIZE)
)]
#[case::two_bad_values("streams: {sse: {enabled: 1}, maxConnections: a}", lines(&["yaml: server.streams.sse.enabled: expected a boolean", "yaml: server.streams.maxConnections: expected an integer"]))]
#[case::a_key_that_is_no_scalar("streams: {sse: {enabled: true}, ? [a] : 1}", lines(&["yaml: server.streams.<name on line 8 column 37>: unknown key: \"<name on line 8 column 37>\""]))]
#[case::a_list_for_the_block_with_two_shapes(
    "inProcessEvaluation: []",
    line("server.inProcessEvaluation", "expected struct")
)]
#[case::a_key_written_twice("streams: {sse: {enabled: true}, sse: {enabled: false}}", lines(&[&format!("yaml: server.streams.sse: {TWICE}")]))]
#[case::the_collector_tagged_null("collector: !!null {banana: 1}", vec![])]
#[case::url_no_address_in_brackets("streams: {sse: {enabled: true, publicUrl: \"http://[x]\"}}", lines(&[BAD_URL]))]
#[case::a_percent_host("streams: {sse: {enabled: true, publicUrl: \"http://%zz\"}}", lines(&[BAD_URL]))]
#[case::url_a_port_alone("streams: {sse: {enabled: true, publicUrl: \"https://:80\"}}", lines(&[BAD_URL]))]
#[case::url_no_host("streams: {sse: {enabled: true, publicUrl: \"https://\"}}", lines(&[BAD_URL]))]
#[case::url_another_scheme("streams: {sse: {enabled: true, publicUrl: \"ftp://h\"}}", lines(&[BAD_URL]))]
#[case::a_space_in_the_host("streams: {sse: {enabled: true, publicUrl: \"http://h a\"}}", lines(&[BAD_URL]))]
#[case::a_bare_ipv6_address("streams: {sse: {enabled: true, publicUrl: \"http://::1:9000\"}}", lines(&[BAD_URL]))]
#[case::upper_case_and_a_port("streams: {sse: {enabled: true, publicUrl: \"HTTPS://Flags.Example.com:443/base/\"}}", vec![])]
#[case::an_ipv6_address_and_a_path("streams: {sse: {enabled: true, publicUrl: \"http://[fd00::1]:9000/path\"}}", vec![])]
#[case::url_a_query(
    "streams: {sse: {enabled: true, publicUrl: \"http://h?a=b\"}}",
    line(URL, "a query or a fragment is not allowed")
)]
// a mapping tagged null is unset in every block
#[case::the_streams_tagged_null("streams: !!null {banana: 1}", vec![])]
#[case::the_segment_size_tagged_null("inProcessEvaluation: {maxInlinedSegmentSize: !!null {banana: 1}}", vec![])]
fn a_server_block_is_refused_with_the_path_and_text_of_semaphore(
    #[case] server: &str,
    #[case] want: Vec<String>,
) {
    assert_eq!(refusals(&format!("  {server}")), want);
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
#[case::a_port_alone(format!("{:?}", "https://:80"), refused_at_1("https://:80", ""))]
#[case::a_port_that_is_no_number(format!("{:?}", "https://a.example.com:http"), refused_at_1("https://a.example.com:http", ""))]
#[case::a_bar_in_the_host(format!("{:?}", "https://a|b"), refused_at_1("https://a|b", ""))]
#[case::no_address_in_brackets(format!("{:?}", "https://[zz]"), refused_at_1("https://[zz]", ""))]
#[case::an_empty_text(format!("{:?}", ""), refused_at_1("", ""))]
#[case::no_slashes(format!("{:?}", "HTTPS:h:443"), refused_at_1("HTTPS:h:443", ""))]
#[case::a_leading_space(format!("{:?}", " https://h"), refused_at_1(" https://h", ""))]
#[case::an_empty_query(format!("{:?}", "https://h?"), refused_at_1("https://h?", "no path, query or fragment: "))]
#[case::no_host(format!("{:?}", "https://"), refused_at_1("https://", ""))]
#[case::two_ports(format!("{:?}", "https://a:80:90"), refused_at_1("https://a:80:90", ""))]
#[case::a_wildcard_host(format!("{:?}", "*.example.com"), refused_at_1("*.example.com", ""))]
#[case::one_slash(format!("{:?}", "https:/h"), refused_at_1("https:/h", ""))]
#[case::a_trailing_space(format!("{:?}", "https://h "), refused_at_1("https://h ", ""))]
#[case::a_dot_path(format!("{:?}", "https://h/."), refused_at_1("https://h/.", "no path, query or fragment: "))]
#[case::an_empty_fragment(format!("{:?}", "https://h#"), refused_at_1("https://h#", "no path, query or fragment: "))]
#[case::a_trailing_slash_after_a_host(format!("{:?}", "https://h/"), refused_at_1("https://h/", "no trailing slash: "))]
#[case::the_place_of_the_bad_entry(
    "\"https://ok.example.com\", \"nope\"".to_owned(),
    refused(&format!("2 \"nope\": {FORM}"))
)]
#[case::credentials_are_not_echoed(
    format!("{:?}", decoded(ENCODED_ORIGIN_WITH_USER)),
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
const ENCODED_BACKSLASH_USER: &str = "aHR0cDovL2FcdXNlcjpwd0Bo";

fn quoted_backslash_url() -> String {
    let url = String::from_utf8(STANDARD.decode(ENCODED_BACKSLASH_USER).unwrap()).unwrap();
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

/// A reload that writes a stream limit with its default reports no pending restart (semaphore compares the block after
/// its defaults).
#[rstest]
#[case::the_cap("maxConnections: 10000")]
#[case::the_lower_end_of_the_window("reconnectMin: 1s")]
#[case::the_upper_end_of_the_window("reconnectMax: 15s")]
fn a_default_written_out_compares_equal_to_an_omitted_one(#[case] written: &str) {
    let streams = |extra: &str| {
        let file = semaffore_testhelpers::bootstrap(&format!(
            "version: 2\nconnections:\n  c: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  streams: {{sse: {{enabled: true}}{extra}}}\n"
        ));
        file.expect("the file loads").server.streams
    };
    assert!(streams("").same_settings(&streams(&format!(", {written}"))));
}
