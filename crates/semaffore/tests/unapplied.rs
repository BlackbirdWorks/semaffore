//! The keys that are read and not applied are named by path, once each, and a key that is applied is not named.

use semaffore::unapplied::keys;
use semaffore_config::Bootstrap;

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n";

#[test]
fn only_a_key_that_nothing_applies_is_named() {
    struct Case {
        name: &'static str,
        extra: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "nothing set",
            extra: "",
            want: &[],
        },
        Case {
            name: "evaluation keys are applied",
            extra: "evaluation: {environment: prod, contextEnrichment: {a: 1}}\n",
            want: &[],
        },
        Case {
            name: "cache dir is applied",
            extra: "cacheDir: /c\n",
            want: &[],
        },
        Case {
            name: "valkey tuning",
            extra: "  v: {type: valkey, addresses: [\"h:6379\"], pipelining: auto, blockingPipeline: 2, forceSingleClient: true, maxRequestsPerSecond: 5}\n",
            want: &[
                "connections.v.maxRequestsPerSecond",
                "connections.v.pipelining",
                "connections.v.blockingPipeline",
                "connections.v.forceSingleClient",
            ],
        },
        Case {
            name: "segments tuning",
            extra: "segments: {waitForStores: true, resolver: {maxOverdue: 3, callTimeout: 1s, default: {breakerFailures: 2, noBreaker: true}}}\n",
            want: &[
                "segments.waitForStores",
                "segments.resolver.maxOverdue",
                "segments.resolver.callTimeout",
                "segments.resolver.default.breakerFailures",
                "segments.resolver.default.noBreaker",
            ],
        },
        Case {
            name: "lru shards",
            extra: "segments: {lru: {maxEntries: 10, shards: 4}}\n",
            want: &["segments.lru.shards"],
        },
        Case {
            name: "false flags are not set",
            extra: "segments: {waitForStores: false}\nserver: {hideBanner: true}\n",
            want: &[],
        },
    ];
    for case in cases {
        let yaml = format!("{HEAD}{}", case.extra);
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        assert_eq!(keys(&bootstrap), case.want, "{}", case.name);
    }
}
