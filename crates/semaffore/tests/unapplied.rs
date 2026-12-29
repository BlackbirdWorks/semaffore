//! Keys that semaphore knows and this relay does not implement are ignored: the file loads, the relay is wired, and one
//! warning names each key by its path. A setting the relay cannot run without still refuses the start.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError};
use semaffore_testhelpers::{capture_logs, install_logs};
use std::path::Path;

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n";
const VALKEY: &str = "  v: {type: valkey, addresses: [\"127.0.0.1:1\"]";
const MESSAGE: &str = "bootstrap keys not supported by this relay are ignored";

/// The `v` connection with these keys, then the rest of the file.
fn valkey(keys: &str, rest: &str) -> String {
    format!("{VALKEY}, {keys}}}\n{rest}")
}

fn paths(bootstrap: &Bootstrap) -> Vec<String> {
    bootstrap.ignored.iter().map(ToString::to_string).collect()
}

/// The Valkey client installs a logger of its own with its first client when the binary has none yet, and the
/// capture of the row that reads the log then never sees a line. So every row that wires installs the capture first.
async fn check(extra: &str, want: &[&str]) {
    install_logs();
    let bootstrap = semaffore_testhelpers::bootstrap(&format!("{HEAD}{extra}")).unwrap();
    assert_eq!(paths(&bootstrap), want);
    let wired = from_bootstrap(&bootstrap, &|name| std::env::var(name).ok()).await;
    assert!(wired.is_ok(), "{:?}", wired.err());
}

#[rstest]
#[case::nothing_set(String::new(), &[])]
#[case::evaluation_keys_are_applied("evaluation: {environment: prod, contextEnrichment: {a: 1}}\n".to_owned(), &[])]
#[case::the_values_that_ask_for_nothing(valkey("pipelining: auto, blockingPipeline: 0, maxRequestsPerSecond: 0, retry: {backoff: 1s}", "segments: {resolver: {default: {breaker: {enabled: false}}}}\n"), &[])]
#[case::switched_off("observability: {metrics: {enabled: false}}\nserver: {hideBanner: true, inProcessEvaluation: false, ops: {pprof: {enabled: false}}}\n".to_owned(), &[])]
#[case::the_bounds_of_in_process_evaluation_are_applied("server: {inProcessEvaluation: {maxInlinedSegmentSize: {ids: 5, bytes: 1KiB}, maxInlinedFlagBytes: 2KiB, maxInlinedFlagSetBytes: 3KiB}}\n".to_owned(), &[])]
#[case::the_resolver_settings_that_are_applied("segments: {resolver: {callTimeout: 1s, maxIdBytes: 9}}\n".to_owned(), &[])]
#[case::an_applied_client_key("  s: {type: s3, region: us-east-1, bucket: b, client: {retryMode: adaptive}}\n".to_owned(), &[])]
#[tokio::test]
async fn keys_that_ask_for_nothing_are_not_named(#[case] extra: String, #[case] want: &[&str]) {
    check(&extra, want).await;
}

#[rstest]
#[case::valkey_client_options(valkey("pipelining: always, blockingPipeline: 2, maxRequestsPerSecond: 5, forceSingleClient: true, flagFiles: [{key: f.json}], client: {maxFlushDelay: 1ms, clientName: n}", ""), &[
                "connections.v.pipelining",
                "connections.v.blockingPipeline",
                "connections.v.flagFiles",
                "connections.v.maxRequestsPerSecond",
                "connections.v.client.clientName",
                "connections.v.client.maxFlushDelay",
            ])]
#[case::s3_client_key("  s: {type: s3, region: us-east-1, bucket: b, client: {useFIPSEndpoint: true}}\n".to_owned(), &["connections.s.client.useFIPSEndpoint"])]
#[case::connection_types_that_no_source_uses("  k: {type: kinesis, region: r, stream: s}\n  d: {type: dynamodb, region: r}\n".to_owned(), &["connections.d.type", "connections.k.type"])]
#[case::cache_dir_is_applied("cacheDir: /c\n".to_owned(), &[])]
#[case::admin_keys("auth: {adminKeys: [{fromEnv: PATH}]}\n".to_owned(), &[])]
#[case::notifiers("notifiers: {a: {kind: slack}}\n".to_owned(), &["notifiers"])]
#[case::flag_set_options("flagSets: {eventAccelerator: {connection: q}, sources: [{connection: fs, prefix: s/}]}\n".to_owned(), &["flagSets.eventAccelerator"])]
#[case::server_endpoints("server: {streams: {sse: {enabled: true, publicUrl: \"https://h\"}, websocket: {enabled: true}}, validateFlags: {}, collector: {maxEvents: 1, maxInFlightSize: 1MiB}, inProcessEvaluation: {enabled: true}, ops: {pprof: {enabled: true}}}\n".to_owned(), &[
                "server.validateFlags",
                "server.collector.maxInFlightSize",
                "server.ops.pprof.enabled",
            ])]
#[case::observability("observability: {metrics: {perFlagLabels: true}, tracing: {spanAttributes: {requestHeaders: [a]}}}\n".to_owned(), &["observability.metrics"])]
#[case::segments("segments: {waitForStores: true, lru: {shards: 4}, resolver: {maxOverdue: 3, callTimeout: 1s, shutdownGrace: 1s, default: {breaker: {failures: 2, cooldown: 1s}}}}\n".to_owned(), &["segments.resolver.maxOverdue", "segments.resolver.shutdownGrace"])]
#[case::exporters(valkey("", "exporters:\n  a: {kind: valkey, connection: v, readConnection: v, eventType: usage, maxBytes: 1MiB, blockTimeout: 1s, overflowPolicy: block}\n  b: {kind: valkey, connection: v, eventType: usage}\n  l: {kind: log, logFormat: x}\n"), &[
                "exporters.l",
                "exporters.a.readConnection",
                "exporters.a.maxBytes",
                "exporters.a.blockTimeout",
                "exporters.a.overflowPolicy",
            ])]
#[tokio::test]
async fn a_key_that_is_not_implemented_loads_wires_and_is_named(
    #[case] extra: String,
    #[case] want: &[&str],
) {
    check(&extra, want).await;
}

/// How the key that `written` starts is told, in the `client` block of the connection `s` of `input`.
fn client_key_told(input: &str, written: &str) -> String {
    let (before, _) = input.split_once(written).expect("written");
    let line = before.matches('\n').count().saturating_add(1);
    let column = before
        .rsplit('\n')
        .next()
        .map_or(0, str::len)
        .saturating_add(1);
    format!("connections.s.client.<name on line {line} column {column}>")
}

#[rstest]
#[case::more_than_twenty_the_fixed_settings_among_them(25, " total=25 more=0")]
#[case::more_than_the_bound(205, " total=205 more=5")]
#[tokio::test]
async fn the_start_logs_one_warning_with_every_path_sorted(
    #[case] keys: usize,
    #[case] totals: &str,
) {
    let client: Vec<String> = (100..100_usize.saturating_add(keys))
        .map(|n| format!("k{n}: value-{n}"))
        .collect();
    let input = format!(
        "{HEAD}  s: {{type: s3, region: us-east-1, bucket: b, client: {{{}}}}}\nauth: {{adminKeys: [{{fromEnv: PATH}}]}}\n",
        client.join(", ")
    );
    let log = capture_logs();
    let bootstrap = semaffore_testhelpers::bootstrap(&input).unwrap();
    assert!(
        from_bootstrap(&bootstrap, &|name| std::env::var(name).ok())
            .await
            .is_ok()
    );
    semaffore::unapplied::warn(&bootstrap.ignored, Path::new("bootstrap.yaml"));
    let text = log.text();
    let lines: Vec<&str> = text.lines().filter(|l| l.contains(MESSAGE)).collect();
    assert_eq!(lines.len(), 1, "{text}");
    let line = lines[0];
    let mut want: Vec<String> = (100..100_usize.saturating_add(keys))
        .map(|n| client_key_told(&input, &format!("k{n}:")))
        .collect();
    want.sort_unstable();
    want.truncate(200);
    let listed = line
        .split_once("keys=")
        .and_then(|(_, rest)| rest.split_once(totals))
        .map(|(keys, _)| keys);
    assert_eq!(listed, Some(want.join(",").as_str()), "{line}");
    assert!(line.contains("WARN"), "{line}");
    assert!(!line.contains("value-"), "{line}");
}

fn with_head(rest: &str) -> String {
    format!("{HEAD}{rest}")
}

#[rstest]
#[case::flag_source_of_another_type(
    with_head("  m: {type: mongodb}\nflagSets: {sources: [{connection: m}]}\n"),
    "connections.m.type: mongodb: not supported"
)]
#[case::segments_file_of_the_default_set_through_another_type("version: 2\nflags: {sources: [{connection: fs, key: a.json}], segments: [{connection: r, key: s}]}\nconnections:\n  fs: {type: file, path: flags}\n  r: {type: redis}\n".to_owned(), "connections.r.type: redis: not supported")]
#[case::exporter_through_another_type(
    with_head(
        "  r: {type: redis}\nexporters: {u: {kind: valkey, connection: r, eventType: usage}}\n"
    ),
    "connections.r.type: redis: not supported"
)]
#[case::unix_socket(
    with_head("server: {unixSocketPath: /run/s}\n"),
    "server.unixSocketPath: not supported"
)]
#[case::sentinel(
    with_head("  v: {type: valkey, sentinel: {addresses: [\"h:1\"], masterName: m}}\n"),
    "connections.v.sentinel"
)]
#[case::unknown_key(with_head("zzUnknown: 1\n"), "unknown field `<name on line ")]
#[case::unknown_type(with_head("  z: {type: zz}\n"), "connections.z.type: invalid value")]
#[case::unknown_key_of_a_served_exporter(
    with_head("exporters: {u: {kind: valkey, zzUnknown: 1}}\n"),
    "exporters.u: unknown field `<name on line "
)]
#[case::wrong_type(with_head("flagSets: {maxObjects: many}\n"), "yaml")]
#[case::invalid_value(
    with_head("flagSets: {maxObjects: -1, sources: [{connection: fs, prefix: s/}]}\n"),
    "flagSets.maxObjects: expected a positive integer"
)]
fn a_setting_the_relay_cannot_run_without_is_refused_and_a_bad_key_stays_an_error(
    #[case] input: String,
    #[case] want: &str,
) {
    let got: Result<Bootstrap, ConfigError> = semaffore_testhelpers::bootstrap(&input);
    let text = got.map_or_else(|err| err.to_string(), |_| "loaded".to_owned());
    assert!(text.contains(want), "{text}");
}
