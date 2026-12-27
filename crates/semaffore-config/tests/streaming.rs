//! `server.streams`, `server.inProcessEvaluation` and `server.collector`: values, error
//! paths and texts (semaphore `server_settings_test.go`, `stream_origins_test.go`, `inprocess_test.go`).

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

#[test]
fn a_bad_stream_value_is_refused_with_the_path_and_text_of_semaphore() {
    const WINDOW: &str =
        "server.streams.reconnectMin: expected at most server.streams.reconnectMax";
    const URL: &str = "server.streams.sse.publicUrl";
    let cases: [(&str, &str, Vec<String>); 16] = [
        (
            "cap",
            "  streams: {sse: {enabled: true}, maxConnections: -1}",
            vec!["server.streams.maxConnections: expected zero (no cap) or more".into()],
        ),
        (
            "per key",
            "  streams: {sse: {enabled: true}, maxConnectionsPerKey: -1}",
            vec!["server.streams.maxConnectionsPerKey: expected zero (no limit) or more".into()],
        ),
        (
            "anonymous",
            "  streams: {sse: {enabled: true}, maxAnonymousConnections: -1}",
            vec!["server.streams.maxAnonymousConnections: expected zero (no limit) or more".into()],
        ),
        (
            "window",
            "  streams: {sse: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}",
            vec![WINDOW.into()],
        ),
        (
            "over the default end",
            "  streams: {sse: {enabled: true}, reconnectMin: 20s}",
            vec![WINDOW.into()],
        ),
        (
            "one stream off",
            "  streams: {sse: {enabled: false}, websocket: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}",
            vec![WINDOW.into()],
        ),
        (
            "both off",
            "  streams: {sse: {enabled: false}, websocket: {enabled: false}, reconnectMin: 20s, reconnectMax: 5s, maxConnections: -1, allowedOrigins: [x]}",
            vec![],
        ),
        (
            "end too long",
            "  streams: {sse: {enabled: true}, reconnectMax: 11m}",
            vec!["server.streams.reconnectMax: expected at most 10m0s".into()],
        ),
        (
            "no hint",
            "  streams: {sse: {enabled: true}, reconnectMax: 0s}",
            vec![],
        ),
        (
            "unknown key",
            "  streams: {sse: {enabled: true}, maxConnection: 5}",
            vec![UNKNOWN_STREAMS.into()],
        ),
        (
            "cap as text",
            "  streams: {sse: {enabled: true}, maxConnections: \"5\"}",
            vec![r"yaml: server.streams.maxConnections: expected an integer".into()],
        ),
        (
            "sse as text",
            "  streams: {sse: {enabled: yes}}",
            vec![r"yaml: server.streams.sse.enabled: expected a boolean".into()],
        ),
        (
            "scheme",
            "  streams: {sse: {enabled: true, publicUrl: \"ftp://f.example.com\"}}",
            vec![format!("{URL}: expected an http or https URL")],
        ),
        (
            "query",
            "  streams: {sse: {enabled: true, publicUrl: \"https://f.example.com/?a=b\"}}",
            vec![format!("{URL}: a query or a fragment is not allowed")],
        ),
        (
            "sse off",
            "  streams: {sse: {enabled: false, publicUrl: \"https://f.example.com\"}}",
            vec![format!(
                "{URL}: must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl"
            )],
        ),
        (
            "delay",
            "  streams: {sse: {inactivityDelaySec: -1}}",
            vec!["server.streams.sse.inactivityDelaySec: expected zero or more seconds".into()],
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
            vec![r"yaml: server.collector.maxEvents: expected an integer".into()],
        ),
        (
            "body as number",
            "  collector: {maxBodySize: 100}",
            vec![r#"yaml: server.collector.maxBodySize: invalid size: write it as a string such as "64KiB""#.into()],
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
            vec!["server.inProcessEvaluation: expected struct".into()],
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
            vec![r#"yaml: server.inProcessEvaluation.maxInlinedFlagSetBytes: invalid size: write it as a string such as "64KiB""#.into()],
        ),
        (
            "unknown bound",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {count: 5}}",
            vec![UNKNOWN_BOUND.into()],
        ),
    ];
    for (name, server, want) in cases {
        assert_eq!(refusals(server), want, "{name}");
    }
}

/// The words of semaphore for a value that does not read, as its loader tells them.
#[test]
fn a_value_that_does_not_read_is_told_in_the_words_of_semaphore() {
    const BOOL: &str = "expected a boolean";
    const STRING: &str = "expected a string";
    const LIST: &str = "invalid YAML: expected a list";
    const MAPPING: &str = "invalid YAML: expected a mapping";
    const TEXT: &str = "invalid duration: write it as a string such as \"10s\"";
    const DELAY: &str = "invalid duration: expected a duration such as \"10s\" (\"0s\" for none)";
    const UNTEXT: &str = "invalid size: write it as a string such as \"64KiB\"";
    const SIZE: &str =
        "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte";
    for (server, path, reason) in [
        (
            "streams: {sse: {enabled: 1}}",
            "server.streams.sse.enabled",
            BOOL,
        ),
        (
            "streams: {sse: {enabled: \"true\"}}",
            "server.streams.sse.enabled",
            BOOL,
        ),
        (
            "streams: {websocket: {enabled: [1]}}",
            "server.streams.websocket.enabled",
            BOOL,
        ),
        (
            "inProcessEvaluation: {enabled: 1}",
            "server.inProcessEvaluation.enabled",
            BOOL,
        ),
        (
            "streams: {reconnectMin: 5}",
            "server.streams.reconnectMin",
            TEXT,
        ),
        (
            "streams: {reconnectMax: [1]}",
            "server.streams.reconnectMax",
            TEXT,
        ),
        (
            "streams: {reconnectMin: abc}",
            "server.streams.reconnectMin",
            DELAY,
        ),
        (
            "streams: {reconnectMax: -1s}",
            "server.streams.reconnectMax",
            DELAY,
        ),
        (
            "collector: {maxBodySize: true}",
            "server.collector.maxBodySize",
            UNTEXT,
        ),
        (
            "collector: {maxBodySize: abc}",
            "server.collector.maxBodySize",
            SIZE,
        ),
        (
            "collector: {maxBodySize: \"0.5B\"}",
            "server.collector.maxBodySize",
            SIZE,
        ),
        (
            "inProcessEvaluation: {maxInlinedSegmentSize: {bytes: x}}",
            "server.inProcessEvaluation.maxInlinedSegmentSize.bytes",
            SIZE,
        ),
        (
            "streams: {sse: {publicUrl: 1}}",
            "server.streams.sse.publicUrl",
            STRING,
        ),
        (
            "streams: {allowedOrigins: [1]}",
            "server.streams.allowedOrigins[0]",
            STRING,
        ),
        (
            "streams: {allowedOrigins: a}",
            "server.streams.allowedOrigins",
            LIST,
        ),
        ("streams: 3", "server.streams", MAPPING),
        ("collector: 3", "server.collector", MAPPING),
        (
            "inProcessEvaluation: {maxInlinedSegmentSize: 3}",
            "server.inProcessEvaluation.maxInlinedSegmentSize",
            MAPPING,
        ),
    ] {
        let want = vec![format!("yaml: {path}: {reason}")];
        assert_eq!(refusals(&format!("  {server}")), want, "{server}");
    }
}

/// A size that is not applied here is refused where semaphore refuses it.
#[test]
fn the_size_in_flight_that_is_not_applied_is_still_checked() {
    const UNTEXT: &str = "invalid size: write it as a string such as \"64KiB\"";
    const SIZE: &str =
        "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte";
    for (value, reason) in [
        ("banana", SIZE),
        ("100", UNTEXT),
        ("-1", UNTEXT),
        ("-1MiB", SIZE),
        ("\"0.5B\"", SIZE),
        ("1PiB", SIZE),
        ("9000000TiB", SIZE),
    ] {
        let server = format!("  collector: {{maxInFlightSize: {value}}}");
        let want = vec![format!("yaml: server.collector.maxInFlightSize: {reason}")];
        assert_eq!(refusals(&server), want, "{value}");
    }
}

/// The walker of semaphore tells every fault of the file at once, in the order of the file.
#[test]
fn every_value_that_does_not_read_is_told_at_once() {
    const TWICE: &str = "duplicate name: key written twice";
    for (name, server, want) in [
        (
            "two bad values",
            "  streams: {sse: {enabled: 1}, maxConnections: a}",
            vec![
                "server.streams.sse.enabled: expected a boolean".to_owned(),
                "server.streams.maxConnections: expected an integer".to_owned(),
            ],
        ),
        (
            "blocks in the order of the file, lists by entry",
            "  collector: {banana: 1}\n  streams:\n    allowedOrigins: [1, ~]\n    zzq: 2\n  inProcessEvaluation: yes please",
            vec![
                "server.collector.banana: unknown key: \"banana\"".to_owned(),
                "server.streams.allowedOrigins[0]: expected a string".to_owned(),
                "server.streams.allowedOrigins[1]: required value missing: empty list entry"
                    .to_owned(),
                "server.streams.zzq: unknown key: \"zzq\"".to_owned(),
                "server.inProcessEvaluation: expected a boolean or an object".to_owned(),
            ],
        ),
        (
            "a merge key and a key that is no string",
            "  streams: {<<: 1, 1: 2}",
            vec![
                "server.streams.<<: unknown key: \"<<\"".to_owned(),
                "server.streams.1: unknown key: \"1\"".to_owned(),
            ],
        ),
        (
            "a key that is no scalar",
            "  streams: {sse: {enabled: true}, ? [a] : 1}",
            vec!["server.streams.: unknown key: \"\"".to_owned()],
        ),
        (
            "keys that are no scalars, with another fault",
            "  streams: {sse: {enabled: 1}, ? {a: b} : 1, ? [c] : 2}",
            vec![
                "server.streams.sse.enabled: expected a boolean".to_owned(),
                "server.streams.: unknown key: \"\"".to_owned(),
                format!("server.streams.: {TWICE}"),
            ],
        ),
        (
            "a list for the block with two shapes",
            "  inProcessEvaluation: []",
            vec!["server.inProcessEvaluation: expected struct".to_owned()],
        ),
        (
            "a key written twice",
            "  streams: {sse: {enabled: true}, sse: {enabled: false}}",
            vec![format!("server.streams.sse: {TWICE}")],
        ),
        (
            "a block and a bound written twice",
            "  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 1, ids: 2}}\n  inProcessEvaluation: true",
            vec![
                format!("server.inProcessEvaluation.maxInlinedSegmentSize.ids: {TWICE}"),
                format!("server.inProcessEvaluation: {TWICE}"),
            ],
        ),
    ] {
        let got: Vec<String> = refusals(server)
            .iter()
            .map(|line| line.trim_start_matches("yaml: ").to_owned())
            .collect();
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn an_allowed_origin_is_an_origin_as_a_browser_sends_it() {
    const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";
    let entry = |text: &str| {
        refusals(&format!(
            "  streams: {{sse: {{enabled: true}}, allowedOrigins: [{text}]}}"
        ))
    };
    let refused = |what: &str| vec![format!("server.streams.allowedOrigins: entry {what}")];
    for good in [
        "\"*\"",
        "\"HTTPS://App.Example.com:8443\", \"http://[::1]:8080\", \"http://localhost\"",
    ] {
        assert_eq!(entry(good), Vec::<String>::new(), "{good}");
    }
    // quoted as Go's `%q` quotes it
    let control = format!(r#"1 "http://a\x01\u00a0b": {FORM}"#);
    assert_eq!(entry("\"http://a\\x01\\u00a0b\""), refused(&control));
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
        on: (false, false),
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
            "  streams:\n  collector:\n  inProcessEvaluation:",
            defaults(),
        ),
        (
            "zero is the default of the collector",
            "  collector: {maxBodySize: 0B, maxEvents: 0, maxInFlightSize: 0B}",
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
            "  streams: {websocket: {enabled: true}, reconnectMin: 2s, reconnectMax: 30s}\n  collector: {maxBodySize: 32MiB, maxEvents: 5, maxInFlightSize: 1.5GiB}",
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

/// `http://a\<user>:<password>@h`: the library ends the host at the backslash, so the password would be part of the path.
const BACKSLASH_CREDENTIALS: &str = "aHR0cDovL2FcdXNlcjpwd0Bo";

// review of pull request 288: a user written `DOMAIN\name` must not slip past the credentials rule
#[test]
fn a_url_with_a_backslash_that_the_library_reads_as_a_slash_is_refused_in_every_setting() {
    let url = String::from_utf8(STANDARD.decode(BACKSLASH_CREDENTIALS).unwrap()).unwrap();
    let url = format!("'{url}'");
    let s3 = |settings: &str| {
        format!(
            "  apiAddress: \":1031\"\nflags:\n  sources:\n    - {{connection: s, key: f.json}}\nconnections:\n  s: {{type: s3, bucket: b, region: r, {settings}}}"
        )
    };
    let server = format!("  streams: {{sse: {{enabled: true, publicUrl: {url}}}}}");
    assert_eq!(
        refusals(&server),
        ["server.streams.sse.publicUrl: expected an http or https URL"]
    );
    let server = format!("  streams: {{sse: {{enabled: true}}, allowedOrigins: [{url}]}}");
    assert_eq!(refusals(&server).len(), 1, "allowedOrigins");
    for (path, settings) in [
        ("connections.s.endpoint", format!("endpoint: {url}")),
        (
            "connections.s.credentials.stsEndpoint",
            format!("credentials: {{type: assumeRole, roleArn: a, stsEndpoint: {url}}}"),
        ),
    ] {
        let file = format!(
            "version: 2\n{}\n",
            s3(&settings).replace("  apiAddress: \":1031\"\n", "")
        );
        let got = semaffore_testhelpers::bootstrap(&file)
            .err()
            .map(|err| err.to_string());
        assert_eq!(
            got,
            Some(format!("{path}: expected an http or https URL")),
            "{path}"
        );
    }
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

#[test]
fn an_unquoted_date_is_told_as_the_wrong_value_of_its_key() {
    for (server, want) in [
        (
            "  streams: {sse: {enabled: 2030-01-01}}",
            "server.streams.sse.enabled: expected a boolean",
        ),
        (
            "  streams: {reconnectMin: 2030-01-01}",
            "server.streams.reconnectMin: invalid duration: write it as a string such as \"10s\"",
        ),
        (
            "  collector: {maxBodySize: 2030-01-01}",
            "server.collector.maxBodySize: invalid size: write it as a string such as \"64KiB\"",
        ),
    ] {
        let got: Vec<String> = refusals(server)
            .iter()
            .map(|line| line.trim_start_matches("yaml: ").to_owned())
            .collect();
        assert_eq!(got, [want], "{server}");
    }
}

/// A URL is one that the `url` library takes; the rules after it (scheme, no user part) are of the settings.
#[test]
fn a_base_url_is_judged_by_the_url_library() {
    const BAD: &str = "server.streams.sse.publicUrl: expected an http or https URL";
    const QUERY: &str = "server.streams.sse.publicUrl: a query or a fragment is not allowed";
    for (url, want) in [
        ("http://[::1", Some(BAD)),
        ("http://[x]", Some(BAD)),
        ("http://%zz", Some(BAD)),
        ("http://h/%zz", None),
        ("https://:80", Some(BAD)),
        ("https://", Some(BAD)),
        ("ftp://h", Some(BAD)),
        ("localhost:9000", Some(BAD)),
        ("http://h a", Some(BAD)),
        ("http://::1:9000", Some(BAD)),
        ("http://[fe80::1%25en0]:80", Some(BAD)),
        ("http://{host}:9000", None),
        ("HTTPS://Flags.Example.com:443/base/", None),
        ("http://[fd00::1]:9000/path", None),
        ("http://h?a=b", Some(QUERY)),
        ("http://h#", Some(QUERY)),
    ] {
        let server = format!("  streams: {{sse: {{enabled: true, publicUrl: \"{url}\"}}}}");
        let want: Vec<String> = want.map(str::to_owned).into_iter().collect();
        assert_eq!(refusals(&server), want, "{url}");
    }
}

// the typed reading takes a mapping tagged null as unset, so the reading of the blocks does too
#[test]
fn a_mapping_tagged_null_is_unset_in_every_block() {
    for server in [
        "  streams: !!null {banana: 1}",
        "  inProcessEvaluation: {maxInlinedSegmentSize: !!null {banana: 1}}",
        "  collector: !!null {banana: 1}",
    ] {
        assert_eq!(refusals(server), Vec::<String>::new(), "{server}");
    }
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
#[test]
fn an_origin_that_semaphore_refuses_is_refused() {
    const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";
    struct Case {
        origin: &'static str,
        problem: &'static str,
    }
    for Case { origin, problem } in [
        Case {
            origin: "HTTPS:h:443",
            problem: "",
        },
        Case {
            origin: " https://h",
            problem: "",
        },
        Case {
            origin: "https:/h",
            problem: "",
        },
        Case {
            origin: "https://h ",
            problem: "",
        },
        Case {
            origin: "https://h/.",
            problem: "no path, query or fragment: ",
        },
        Case {
            origin: "https://h?",
            problem: "no path, query or fragment: ",
        },
        Case {
            origin: "https://h#",
            problem: "no path, query or fragment: ",
        },
        Case {
            origin: "https://h/",
            problem: "no trailing slash: ",
        },
    ] {
        let file = format!(
            "version: 2\nflags: {{sources: [{{connection: f, key: a.yaml}}]}}\nconnections: {{f: {{type: file, path: d}}}}\nserver:\n  streams: {{sse: {{enabled: true}}, allowedOrigins: [\"{origin}\"]}}\n"
        );
        let got = semaffore_testhelpers::bootstrap(&file)
            .err()
            .map(|error| error.to_string());
        let want = format!("entry 1 \"{origin}\": {problem}{FORM}");
        assert!(
            got.as_deref().is_some_and(|got| got.contains(&want)),
            "{origin}: {got:?}"
        );
    }
}
