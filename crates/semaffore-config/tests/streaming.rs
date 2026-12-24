//! `server.streams`, `server.ofrepEventStream`, `server.inProcessEvaluation` and `server.collector`: values, error
//! paths and texts (semaphore `server_settings_test.go`, `stream_origins_test.go`, `inprocess_test.go`).

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{Bootstrap, ConfigError};

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";

/// `https://user:pw@a.example.com`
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
            ConfigError::Yaml(_) => out.push("yaml".to_owned()),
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

#[test]
fn a_bad_stream_value_is_refused_with_the_path_and_text_of_semaphore() {
    const WINDOW: &str =
        "server.streams.reconnectMin: expected at most server.streams.reconnectMax";
    const URL: &str = "server.ofrepEventStream.baseUrl";
    let cases: [(&str, &str, Vec<String>); 16] = [
        (
            "cap",
            "  streams: {maxConnections: -1}",
            vec!["server.streams.maxConnections: expected zero (no cap) or more".into()],
        ),
        (
            "per key",
            "  streams: {maxConnectionsPerKey: -1}",
            vec!["server.streams.maxConnectionsPerKey: expected zero (no limit) or more".into()],
        ),
        (
            "anonymous",
            "  streams: {maxAnonymousConnections: -1}",
            vec!["server.streams.maxAnonymousConnections: expected zero (no limit) or more".into()],
        ),
        (
            "window",
            "  streams: {reconnectMin: 20s, reconnectMax: 5s}",
            vec![WINDOW.into()],
        ),
        (
            "over the default end",
            "  streams: {reconnectMin: 20s}",
            vec![WINDOW.into()],
        ),
        (
            "one stream off",
            "  streams: {sse: false, reconnectMin: 20s, reconnectMax: 5s}",
            vec![WINDOW.into()],
        ),
        (
            "both off",
            "  streams: {sse: false, websocket: false, reconnectMin: 20s, reconnectMax: 5s, maxConnections: -1, allowedOrigins: [x]}",
            vec![],
        ),
        (
            "end too long",
            "  streams: {reconnectMax: 11m}",
            vec!["server.streams.reconnectMax: expected at most 10m0s".into()],
        ),
        ("no hint", "  streams: {reconnectMax: 0s}", vec![]),
        (
            "unknown key",
            "  streams: {maxConnection: 5}",
            vec!["yaml".into()],
        ),
        (
            "cap as text",
            "  streams: {maxConnections: \"5\"}",
            vec!["yaml".into()],
        ),
        ("sse as text", "  streams: {sse: yes}", vec!["yaml".into()]),
        (
            "scheme",
            "  ofrepEventStream: {baseUrl: \"ftp://f.example.com\"}",
            vec![format!("{URL}: expected an http or https URL")],
        ),
        (
            "query",
            "  ofrepEventStream: {baseUrl: \"https://f.example.com/?a=b\"}",
            vec![format!("{URL}: a query or a fragment is not allowed")],
        ),
        (
            "sse off",
            "  streams: {sse: false}\n  ofrepEventStream: {baseUrl: \"https://f.example.com\"}",
            vec![format!(
                "{URL}: must not be set while server.streams.sse is false: the answers would point clients at a stream that is not served"
            )],
        ),
        (
            "delay",
            "  ofrepEventStream: {inactivityDelaySec: -1}",
            vec![
                "server.ofrepEventStream.inactivityDelaySec: expected zero or more seconds".into(),
            ],
        ),
    ];
    for (name, server, want) in cases {
        assert_eq!(refusals(server), want, "{name}");
    }
}

#[test]
fn a_bad_collector_or_in_process_value_is_refused_with_the_path_and_text_of_semaphore() {
    const FLAG: &str = "server.inProcessEvaluation.maxInlinedFlagBytes: expected a size from one byte up to 4MiB, such as \"256KiB\"";
    const SET: &str = "server.inProcessEvaluation.maxInlinedFlagSetBytes: expected a size from one byte up to 64MiB, such as \"8MiB\"";
    const IDS: &str = "server.inProcessEvaluation.maxInlinedSegmentSize.ids: expected a number from 1 up to 10000";
    const BYTES: &str = "server.inProcessEvaluation.maxInlinedSegmentSize.bytes: expected a size from one byte (room for one id) up to 1MiB, such as \"64KiB\"";
    const KIND: &str = "server.inProcessEvaluation: expected a boolean or an object";
    let cases: [(&str, &str, Vec<String>); 14] = [
        (
            "events",
            "  collector: {maxEvents: -1}",
            vec!["server.collector.maxEvents: expected zero (the default) or more".into()],
        ),
        (
            "events as text",
            "  collector: {maxEvents: lots}",
            vec!["yaml".into()],
        ),
        (
            "body as number",
            "  collector: {maxBodySize: 100}",
            vec!["yaml".into()],
        ),
        (
            "string",
            "  inProcessEvaluation: yes please",
            vec![KIND.into()],
        ),
        ("number", "  inProcessEvaluation: 1", vec![KIND.into()]),
        (
            "sequence",
            "  inProcessEvaluation: [true]",
            vec![KIND.into()],
        ),
        (
            "ids low",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0}}",
            vec![IDS.into()],
        ),
        (
            "ids high",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 10001}}",
            vec![IDS.into()],
        ),
        (
            "bytes high",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 2MiB}}",
            vec![BYTES.into()],
        ),
        (
            "bytes zero",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 0B}}",
            vec![BYTES.into()],
        ),
        (
            "flag bytes",
            "  inProcessEvaluation: {maxInlinedFlagBytes: 5MiB}",
            vec![FLAG.into()],
        ),
        (
            "set bytes",
            "  inProcessEvaluation: {maxInlinedFlagSetBytes: 65MiB}",
            vec![SET.into()],
        ),
        (
            "set bytes as number",
            "  inProcessEvaluation: {maxInlinedFlagSetBytes: 100}",
            vec!["yaml".into()],
        ),
        (
            "unknown bound",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {count: 5}}",
            vec!["yaml".into()],
        ),
    ];
    for (name, server, want) in cases {
        assert_eq!(refusals(server), want, "{name}");
    }
}

#[test]
fn an_allowed_origin_is_an_origin_as_a_browser_sends_it() {
    const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";
    let entry = |text: &str| refusals(&format!("  streams: {{allowedOrigins: [{text}]}}"));
    let refused = |what: &str| vec![format!("server.streams.allowedOrigins: entry {what}")];
    for good in [
        "\"*\"",
        "\"HTTPS://App.Example.com:8443\", \"http://[::1]:8080\", \"http://localhost\"",
    ] {
        assert_eq!(entry(good), Vec::<String>::new(), "{good}");
    }
    for (origin, reason) in [
        ("https://a.example.com/", "no trailing slash: "),
        ("https://a.example.com/app", "no path, query or fragment: "),
        ("https://a.example.com?x=1", "no path, query or fragment: "),
        ("https://a.example.com#top", "no path, query or fragment: "),
        ("a.example.com", ""),
        ("ftp://a.example.com", ""),
        ("https://", ""),
        ("https://:80", ""),
        ("https://a.example.com:http", ""),
        ("https://a:80:90", ""),
        ("https://a|b", ""),
        ("https://[zz]", ""),
        ("", ""),
        ("*.example.com", ""),
    ] {
        let want = refused(&format!("1 {origin:?}: {reason}{FORM}"));
        assert_eq!(entry(&format!("{origin:?}")), want, "{origin}");
    }
    assert_eq!(
        entry("\"https://ok.example.com\", \"nope\""),
        refused(&format!("2 \"nope\": {FORM}")),
        "the place of the bad entry"
    );
    let secret = STANDARD.decode(ORIGIN_WITH_CREDENTIALS).expect("base64");
    let secret = String::from_utf8(secret).expect("utf-8");
    assert_eq!(
        entry(&format!("{secret:?}")),
        refused(&format!("1 (not shown): {FORM}")),
        "credentials are not echoed"
    );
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

#[test]
fn the_defaults_and_the_given_values() {
    let defaults = || Limits {
        on: (true, true),
        streams: [Some(10_000), Some(5_000), Some(2_500)],
        window: (Duration::from_secs(1), Duration::from_secs(15)),
        in_process: (false, [1000, 65_536, 262_144, 8_388_608]),
        collector: (16_777_216, 20_000),
    };
    let shares = |streams| Limits {
        streams,
        ..defaults()
    };
    let cases = [
        ("nothing", "  hideBanner: false", defaults()),
        (
            "null blocks",
            "  streams:\n  collector:\n  inProcessEvaluation:\n  ofrepEventStream:",
            defaults(),
        ),
        (
            "zero is the default of the collector",
            "  collector: {maxBodySize: 0B, maxEvents: 0}",
            defaults(),
        ),
        (
            "no cap, no share",
            "  streams: {maxConnections: 0}",
            shares([None, None, None]),
        ),
        (
            "a share is at least one",
            "  streams: {maxConnections: 1}",
            shares([Some(1), Some(1), Some(1)]),
        ),
        (
            "given shares",
            "  streams: {maxConnections: 500, maxConnectionsPerKey: 0, maxAnonymousConnections: 7}",
            shares([Some(500), None, Some(7)]),
        ),
        (
            "true",
            "  inProcessEvaluation: true",
            Limits {
                in_process: (true, [1000, 65_536, 262_144, 8_388_608]),
                ..defaults()
            },
        ),
        (
            "an object",
            "  inProcessEvaluation: {enabled: true, maxInlinedSegmentSize: {ids: 5, bytes: 1KiB}, maxInlinedFlagBytes: 4MiB, maxInlinedFlagSetBytes: 64MiB}",
            Limits {
                in_process: (true, [5, 1024, 4_194_304, 67_108_864]),
                ..defaults()
            },
        ),
        (
            "all given",
            "  streams: {sse: false, reconnectMin: 2s, reconnectMax: 30s}\n  collector: {maxBodySize: 32MiB, maxEvents: 5}",
            Limits {
                on: (false, true),
                window: (Duration::from_secs(2), Duration::from_secs(30)),
                collector: (33_554_432, 5),
                ..defaults()
            },
        ),
    ];
    for (name, server, want) in cases {
        assert_eq!(limits(server).unwrap(), want, "{name}");
    }
}

#[test]
fn the_keys_are_still_named_as_not_applied() {
    let file = read("  streams: {sse: true}\n  collector: {maxEvents: 5}\n  inProcessEvaluation: true\n  ofrepEventStream: {baseUrl: \"https://f.example.com\", inactivityDelaySec: 3}")
        .expect("a good file");
    let mut keys: Vec<String> = file.ignored.iter().map(ToString::to_string).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "server.collector",
            "server.inProcessEvaluation",
            "server.ofrepEventStream",
            "server.streams",
        ]
    );
    let stream = file.server.ofrep_event_stream;
    assert_eq!(
        (stream.base_url(), stream.inactivity_delay_sec()),
        (Some("https://f.example.com"), Some(3))
    );
}

/// semaphore `bytesize.go`: a size written as non-zero that is no whole byte is refused, not taken as the default.
#[test]
fn a_size_below_one_byte_is_refused() {
    let cases = [
        "  collector: {maxBodySize: 0.0001KiB}",
        "  collector: {maxBodySize: 0.0000001MiB}",
        "  inProcessEvaluation: {maxInlinedFlagBytes: 0.0001KiB}",
    ];
    for server in cases {
        let got = read(server).err().map(|err| err.to_string());
        assert!(
            got.as_deref()
                .is_some_and(|text| text.contains("invalid size: the size is below one byte")),
            "{server}: {got:?}"
        );
    }
}
