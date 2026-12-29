//! Keys that semaphore knows and this relay does not implement are ignored: the file loads, the relay is wired, and one
//! warning names each key by its path. A setting the relay cannot run without still refuses the start.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use from_bootstrap::from_bootstrap;
use semaffore_config::{Bootstrap, ConfigError};
use semaffore_testhelpers::{capture_logs, install_logs};
use std::path::Path;

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n";
const VALKEY: &str = "  v: {type: valkey, addresses: [\"127.0.0.1:1\"]";
const MESSAGE: &str = "bootstrap keys not supported by this relay are ignored";

struct Case {
    name: &'static str,
    input: String,
    want: &'static [&'static str],
}

fn case(name: &'static str, extra: &str, want: &'static [&'static str]) -> Case {
    Case {
        name,
        input: format!("{HEAD}{extra}"),
        want,
    }
}

fn valkey(name: &'static str, keys: &str, rest: &str, want: &'static [&'static str]) -> Case {
    case(name, &format!("{VALKEY}, {keys}}}\n{rest}"), want)
}

fn paths(bootstrap: &Bootstrap) -> Vec<String> {
    bootstrap.ignored.iter().map(ToString::to_string).collect()
}

/// The Valkey client installs a logger of its own with its first client when the binary has none yet, and the
/// capture of the row that reads the log then never sees a line. So every row that wires installs the capture first.
async fn check(cases: Vec<Case>) {
    install_logs();
    for case in cases {
        let bootstrap = semaffore_testhelpers::bootstrap(&case.input)
            .unwrap_or_else(|err| panic!("{}: {err}", case.name));
        assert_eq!(paths(&bootstrap), case.want, "{}", case.name);
        let wired = from_bootstrap(&bootstrap, &|name| std::env::var(name).ok()).await;
        assert!(wired.is_ok(), "{}: {:?}", case.name, wired.err());
    }
}

#[tokio::test]
async fn keys_that_ask_for_nothing_are_not_named() {
    check(vec![
        case("nothing set", "", &[]),
        case("evaluation keys are applied", "evaluation: {environment: prod, contextEnrichment: {a: 1}}\n", &[]),
        valkey(
            "the values that ask for nothing",
            "pipelining: auto, blockingPipeline: 0, maxRequestsPerSecond: 0, retry: {backoff: 1s}",
            "segments: {resolver: {default: {breaker: {enabled: false}}}}\n",
            &[],
        ),
        case(
            "switched off",
            "observability: {metrics: {enabled: false}}\nserver: {hideBanner: true, inProcessEvaluation: false, ops: {pprof: {enabled: false}}}\n",
            &[],
        ),
        case(
            "the bounds of in-process evaluation are applied",
            "server: {inProcessEvaluation: {maxInlinedSegmentSize: {ids: 5, bytes: 1KiB}, maxInlinedFlagBytes: 2KiB, maxInlinedFlagSetBytes: 3KiB}}\n",
            &[],
        ),
        case(
            "the resolver settings that are applied",
            "segments: {resolver: {callTimeout: 1s, maxIdBytes: 9}}\n",
            &[],
        ),
        case(
            "an applied client key",
            "  s: {type: s3, region: us-east-1, bucket: b, client: {retryMode: adaptive}}\n",
            &[],
        ),
    ])
    .await;
}

#[tokio::test]
async fn a_key_that_is_not_implemented_loads_wires_and_is_named() {
    check(vec![
        valkey(
            "valkey client options",
            "pipelining: always, blockingPipeline: 2, maxRequestsPerSecond: 5, forceSingleClient: true, flagFiles: [{key: f.json}], client: {maxFlushDelay: 1ms, clientName: n}",
            "",
            &[
                "connections.v.pipelining",
                "connections.v.blockingPipeline",
                "connections.v.flagFiles",
                "connections.v.maxRequestsPerSecond",
                "connections.v.client.clientName",
                "connections.v.client.maxFlushDelay",
            ],
        ),
        case(
            "s3 client key",
            "  s: {type: s3, region: us-east-1, bucket: b, client: {useFIPSEndpoint: true}}\n",
            &["connections.s.client.useFIPSEndpoint"],
        ),
        case(
            "connection types that no source uses",
            "  k: {type: kinesis, region: r, stream: s}\n  d: {type: dynamodb, region: r}\n",
            &["connections.d.type", "connections.k.type"],
        ),
        case("cache dir is applied", "cacheDir: /c\n", &[]),
        // read for the key collision rule, so not ignored
        case("admin keys", "auth: {adminKeys: [{fromEnv: PATH}]}\n", &[]),
        case("notifiers", "notifiers: {a: {kind: slack}}\n", &["notifiers"]),
        case(
            "flag set options",
            "flagSets: {eventAccelerator: {connection: q}, sources: [{connection: fs, prefix: s/}]}\n",
            &["flagSets.eventAccelerator"],
        ),
        case(
            "server endpoints",
            "server: {streams: {sse: {enabled: true, publicUrl: \"https://h\"}, websocket: {enabled: true}}, validateFlags: {}, collector: {maxEvents: 1, maxInFlightSize: 1MiB}, inProcessEvaluation: {enabled: true}, ops: {pprof: {enabled: true}}}\n",
            &[
                "server.validateFlags",
                "server.collector.maxInFlightSize",
                "server.ops.pprof.enabled",
            ],
        ),
        case(
            "observability",
            "observability: {metrics: {perFlagLabels: true}, tracing: {spanAttributes: {requestHeaders: [a]}}}\n",
            &["observability.metrics"],
        ),
        case(
            "segments",
            "segments: {waitForStores: true, lru: {shards: 4}, resolver: {maxOverdue: 3, callTimeout: 1s, shutdownGrace: 1s, default: {breaker: {failures: 2, cooldown: 1s}}}}\n",
            &["segments.resolver.maxOverdue", "segments.resolver.shutdownGrace"],
        ),
        valkey(
            "exporters",
            "",
            "exporters:\n  a: {kind: valkey, connection: v, readConnection: v, eventType: usage, maxBytes: 1MiB, blockTimeout: 1s, overflowPolicy: block}\n  b: {kind: valkey, connection: v, eventType: usage}\n  l: {kind: log, logFormat: x}\n",
            &[
                "exporters.l",
                "exporters.a.readConnection",
                "exporters.a.maxBytes",
                "exporters.a.blockTimeout",
                "exporters.a.overflowPolicy",
            ],
        ),
    ])
    .await;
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

#[tokio::test]
async fn the_start_logs_one_warning_with_every_path_sorted() {
    struct Lines {
        name: &'static str,
        keys: usize,
        totals: &'static str,
    }
    let cases = [
        Lines {
            name: "more than twenty, the fixed settings among them",
            keys: 25,
            totals: " total=25 more=0",
        },
        Lines {
            name: "more than the bound",
            keys: 205,
            totals: " total=205 more=5",
        },
    ];
    for case in cases {
        let client: Vec<String> = (100..100 + case.keys)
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
                .is_ok(),
            "{}",
            case.name
        );
        semaffore::unapplied::warn(&bootstrap.ignored, Path::new("bootstrap.yaml"));
        let text = log.text();
        let lines: Vec<&str> = text.lines().filter(|l| l.contains(MESSAGE)).collect();
        assert_eq!(lines.len(), 1, "{}: {text}", case.name);
        let line = lines[0];
        let mut want: Vec<String> = (100..100 + case.keys)
            .map(|n| client_key_told(&input, &format!("k{n}:")))
            .collect();
        want.sort_unstable();
        want.truncate(200);
        let listed = line
            .split_once("keys=")
            .and_then(|(_, rest)| rest.split_once(case.totals))
            .map(|(keys, _)| keys);
        assert_eq!(
            listed,
            Some(want.join(",").as_str()),
            "{}: {line}",
            case.name
        );
        assert!(line.contains("WARN"), "{}: {line}", case.name);
        assert!(!line.contains("value-"), "{}: {line}", case.name);
    }
}

#[test]
fn a_setting_the_relay_cannot_run_without_is_refused_and_a_bad_key_stays_an_error() {
    struct Refusal {
        name: &'static str,
        input: String,
        want: &'static str,
    }
    let refusal = |name, extra: &str, want| Refusal {
        name,
        input: format!("{HEAD}{extra}"),
        want,
    };
    let cases = [
        refusal(
            "flag source of another type",
            "  m: {type: mongodb}\nflagSets: {sources: [{connection: m}]}\n",
            "connections.m.type: mongodb: not supported",
        ),
        Refusal {
            name: "segments file of the default set through another type",
            input: "version: 2\nflags: {sources: [{connection: fs, key: a.json}], segments: [{connection: r, key: s}]}\nconnections:\n  fs: {type: file, path: flags}\n  r: {type: redis}\n".to_owned(),
            want: "connections.r.type: redis: not supported",
        },
        refusal(
            "exporter through another type",
            "  r: {type: redis}\nexporters: {u: {kind: valkey, connection: r, eventType: usage}}\n",
            "connections.r.type: redis: not supported",
        ),
        refusal(
            "unix socket",
            "server: {unixSocketPath: /run/s}\n",
            "server.unixSocketPath: not supported",
        ),
        refusal(
            "sentinel",
            "  v: {type: valkey, sentinel: {addresses: [\"h:1\"], masterName: m}}\n",
            "connections.v.sentinel",
        ),
        refusal("unknown key", "zzUnknown: 1\n", "unknown field `<name on line "),
        refusal(
            "unknown type",
            "  z: {type: zz}\n",
            "connections.z.type: invalid value",
        ),
        refusal(
            "unknown key of a served exporter",
            "exporters: {u: {kind: valkey, zzUnknown: 1}}\n",
            "exporters.u: unknown field `<name on line ",
        ),
        refusal("wrong type", "flagSets: {maxObjects: many}\n", "yaml"),
        refusal(
            "invalid value",
            "flagSets: {maxObjects: -1, sources: [{connection: fs, prefix: s/}]}\n",
            "flagSets.maxObjects: expected a positive integer",
        ),
    ];
    for case in cases {
        let got: Result<Bootstrap, ConfigError> = semaffore_testhelpers::bootstrap(&case.input);
        let text = got.map_or_else(|err| err.to_string(), |_| "loaded".to_owned());
        assert!(text.contains(case.want), "{}: {text}", case.name);
    }
}
