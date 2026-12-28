//! The bounds of an exporter entry (semaphore `Exporter` and `ExporterRetry` tags): a value outside one is refused at
//! its key path, and no negative number reaches the wiring.

use rstest::rstest;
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

#[rstest]
#[case::in_range("    maxEventInMemory: 1\n    retry: {maxAttempts: 20, initialBackoff: 1s, maxBackoff: 10m, maxElapsed: 1h}\n", &[])]
#[case::maxeventinmemory_0("    maxEventInMemory: 0\n", &["exporters.u.maxEventInMemory"])]
#[case::maxeventinmemory_minus_5("    maxEventInMemory: -5\n", &["exporters.u.maxEventInMemory"])]
#[case::maxbytes_in_petabytes("    maxBytes: 1PiB\n", &["yaml"])]
#[case::maxbytes_in_exabytes("    maxBytes: 1 EB\n", &["yaml"])]
#[case::maxattempts_0("    retry: {maxAttempts: 0}\n", &["exporters.u.retry.maxAttempts"])]
#[case::maxattempts_minus_1("    retry: {maxAttempts: -1}\n", &["exporters.u.retry.maxAttempts"])]
#[case::maxattempts_21("    retry: {maxAttempts: 21}\n", &["exporters.u.retry.maxAttempts"])]
#[case::initial_above_max_backoff("    retry: {initialBackoff: 2s, maxBackoff: 1s}\n", &["exporters.u.retry.initialBackoff"])]
#[case::maxelapsed_above_1h("    retry: {maxElapsed: 2h}\n", &["exporters.u.retry.maxElapsed"])]
#[case::flushinterval_below_100ms("    flushInterval: 50ms\n", &["exporters.u.flushInterval"])]
#[case::blocktimeout_above_10s("    blockTimeout: 11s\n", &["exporters.u.blockTimeout"])]
#[case::draintimeout_above_10m("    drainTimeout: 11m\n", &["exporters.u.drainTimeout"])]
#[case::maxbytes_above_1gib("    maxBytes: 2GiB\n", &["exporters.u.maxBytes"])]
#[case::rollup_is_not_a_valkey_key("    rollUp: false\n", &["exporters.u.rollUp"])]
fn an_exporter_value_outside_its_bound_is_refused_at_its_key(
    #[case] extra: &str,
    #[case] want: &[&str],
) {
    assert_eq!(refused_at(extra), want);
}
