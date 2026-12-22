//! The keys that are read and not applied are named by path, once each, and a key that is applied is not named.

use semaffore::unapplied::{keys, refused};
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
            name: "cache dir",
            extra: "cacheDir: /c\n",
            want: &["cacheDir"],
        },
        Case {
            name: "keys left to other work",
            extra: "  v: {type: valkey, addresses: [\"h:6379\"], forceSingleClient: true}\nsegments: {waitForStores: true}\n",
            want: &["connections.v.forceSingleClient", "segments.waitForStores"],
        },
        Case {
            name: "keys semaphore does not act on either",
            extra: "  v: {type: valkey, addresses: [\"h:6379\"], maxRequestsPerSecond: 5, retry: {backoff: 1s}}\nsegments: {resolver: {default: {noBreaker: true}}}\n",
            want: &[],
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

#[test]
fn a_key_that_semaphore_acts_on_and_this_relay_cannot_is_refused_by_name() {
    struct Case {
        name: &'static str,
        extra: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "valkey pipelining",
            extra: "  v: {type: valkey, addresses: [\"h:6379\"], pipelining: always, blockingPipeline: 2}\n",
            want: &["connections.v.pipelining", "connections.v.blockingPipeline"],
        },
        Case {
            name: "the automatic pipelining",
            extra: "  v: {type: valkey, addresses: [\"h:6379\"], pipelining: auto, blockingPipeline: 0}\n",
            want: &[],
        },
        Case {
            name: "flag set bound",
            extra: "flagSets: {maxObjects: 5, sources: [{connection: fs, prefix: s/}]}\n",
            want: &["flagSets.maxObjects"],
        },
        Case {
            name: "segment resolver",
            extra: "segments: {lru: {shards: 4}, resolver: {maxOverdue: 3, callTimeout: 1s, shutdownGrace: 1s, default: {breakerFailures: 2, breakerCooldown: 1s}}}\n",
            want: &[
                "segments.lru.shards",
                "segments.resolver.maxOverdue",
                "segments.resolver.callTimeout",
                "segments.resolver.shutdownGrace",
                "segments.resolver.default.breakerFailures",
                "segments.resolver.default.breakerCooldown",
            ],
        },
        Case {
            name: "metrics",
            extra: "observability: {metrics: {perFlagLabels: true}}\n",
            want: &["observability.metrics"],
        },
        Case {
            name: "metrics off",
            extra: "observability: {metrics: {enabled: false}}\n",
            want: &[],
        },
    ];
    for case in cases {
        let yaml = format!("{HEAD}{}", case.extra);
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        assert_eq!(refused(&bootstrap), case.want, "{}", case.name);
    }
}
