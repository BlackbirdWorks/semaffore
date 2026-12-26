//! The bounds of an exporter entry (semaphore `Exporter` and `ExporterRetry` tags): a value outside one is refused at
//! its key path, and no negative number reaches the wiring.

use semaffore_config::ConfigError;

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n  v: {type: valkey, addresses: [\"h:6379\"]}\nexporters:\n  u:\n    kind: valkey\n    connection: v\n    eventType: usage\n";

fn paths(err: &ConfigError, out: &mut Vec<String>) {
    match err {
        ConfigError::Many(all) => all.iter().for_each(|e| paths(e, out)),
        ConfigError::Invalid { path, .. } => out.push(path.clone()),
        ConfigError::NotSupported { key } => out.push(format!("not supported: {key}")),
        ConfigError::Yaml(_) => out.push("yaml".to_owned()),
        ConfigError::Read(_) => out.push("read".to_owned()),
        ConfigError::SetFileKeys { .. } => out.push("set file".to_owned()),
    }
}

fn refused_at(extra: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Err(err) = semaffore_testhelpers::bootstrap(&format!("{HEAD}{extra}")) {
        paths(&err, &mut out);
    }
    out
}

#[test]
fn an_exporter_value_outside_its_bound_is_refused_at_its_key() {
    struct Case {
        name: &'static str,
        extra: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "in range",
            extra: "    maxEventInMemory: 1\n    retry: {maxAttempts: 20, initialBackoff: 1s, maxBackoff: 10m, maxElapsed: 1h}\n",
            want: &[],
        },
        Case {
            name: "maxEventInMemory 0",
            extra: "    maxEventInMemory: 0\n",
            want: &["exporters.u.maxEventInMemory"],
        },
        Case {
            name: "maxEventInMemory -5",
            extra: "    maxEventInMemory: -5\n",
            want: &["exporters.u.maxEventInMemory"],
        },
        Case {
            name: "maxBytes in petabytes",
            extra: "    maxBytes: 1PiB\n",
            want: &["yaml"],
        },
        Case {
            name: "maxBytes in exabytes",
            extra: "    maxBytes: 1 EB\n",
            want: &["yaml"],
        },
        Case {
            name: "maxAttempts 0",
            extra: "    retry: {maxAttempts: 0}\n",
            want: &["exporters.u.retry.maxAttempts"],
        },
        Case {
            name: "maxAttempts -1",
            extra: "    retry: {maxAttempts: -1}\n",
            want: &["exporters.u.retry.maxAttempts"],
        },
        Case {
            name: "maxAttempts 21",
            extra: "    retry: {maxAttempts: 21}\n",
            want: &["exporters.u.retry.maxAttempts"],
        },
        Case {
            name: "initial above max backoff",
            extra: "    retry: {initialBackoff: 2s, maxBackoff: 1s}\n",
            want: &["exporters.u.retry.initialBackoff"],
        },
        Case {
            name: "maxElapsed above 1h",
            extra: "    retry: {maxElapsed: 2h}\n",
            want: &["exporters.u.retry.maxElapsed"],
        },
        Case {
            name: "flushInterval below 100ms",
            extra: "    flushInterval: 50ms\n",
            want: &["exporters.u.flushInterval"],
        },
        Case {
            name: "blockTimeout above 10s",
            extra: "    blockTimeout: 11s\n",
            want: &["exporters.u.blockTimeout"],
        },
        Case {
            name: "drainTimeout above 10m",
            extra: "    drainTimeout: 11m\n",
            want: &["exporters.u.drainTimeout"],
        },
        Case {
            name: "maxBytes above 1GiB",
            extra: "    maxBytes: 2GiB\n",
            want: &["exporters.u.maxBytes"],
        },
        Case {
            name: "rollUp is not a valkey key",
            extra: "    rollUp: false\n",
            want: &["exporters.u.rollUp"],
        },
    ];
    for case in cases {
        assert_eq!(refused_at(case.extra), case.want, "{}", case.name);
    }
}
