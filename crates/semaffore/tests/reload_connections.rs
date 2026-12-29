//! A reload cannot add a connection, whichever block names it.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use from_bootstrap::from_bootstrap;
use semaffore::reload::{Outcome, read_again};
use semaffore_config::{ConfigError, Overrides};

const RUNNING: &str = "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  db: {type: redis}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";

#[tokio::test]
async fn a_reload_that_names_a_new_connection_is_refused() {
    struct Case {
        name: &'static str,
        next: &'static str,
        /// The setting the refusal names, none when the reload is taken.
        want_refused: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "the same file",
            next: RUNNING,
            want_refused: None,
        },
        Case {
            name: "a new connection used by the flag sources",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: more, key: a.yaml}]\n",
            want_refused: Some("flags.sources"),
        },
        Case {
            name: "a new connection used only by the segments of the default flag set",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: more, key: s.yaml}]\n",
            want_refused: Some("flags.segments"),
        },
        Case {
            name: "flags on a connection that runs as a segment store",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: store, key: a.yaml}]\n",
            want_refused: Some("flags.sources"),
        },
        Case {
            name: "segments on a connection that runs as a segment store",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: store, key: s.yaml}]\n",
            want_refused: Some("flags.segments"),
        },
        Case {
            name: "flags on a connection that started with a type with no adapter",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  db: {type: file, path: other}\nflags:\n  sources: [{connection: db, key: a.yaml}]\n",
            want_refused: Some("flags.sources"),
        },
        Case {
            name: "flag sets on a connection that started with a type with no adapter",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  db: {type: file, path: other}\nflagSets:\n  sources: [{connection: db, prefix: sets/}]\n",
            want_refused: Some("flagSets.sources"),
        },
        Case {
            name: "segments on a connection that runs",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: fs, key: s.yaml}]\n",
            want_refused: None,
        },
        Case {
            name: "a new connection used by the flag sets",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflagSets:\n  sources: [{connection: more, prefix: sets/}]\n",
            want_refused: Some("flagSets.sources"),
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, case.next).unwrap();
        let running = semaffore_testhelpers::bootstrap(RUNNING).unwrap();
        let got = read_again(&path, &Overrides::default(), &running, &|_| None).await;
        let refused = match &got {
            Err(semaffore::app::RunError::Config(ConfigError::Invalid { path, .. })) => {
                Some(path.as_str())
            }
            _ => None,
        };
        assert_eq!(refused, case.want_refused, "{}: {got:?}", case.name);
        if case.want_refused.is_none() {
            assert!(
                matches!(
                    got.as_ref().map(|read| &read.outcome),
                    Ok(Outcome::Unchanged | Outcome::NeedsRestart(_))
                ),
                "{}: {got:?}",
                case.name
            );
        }
    }
}

/// What a reload refuses for a connection that runs without a flag source, the start refuses too.
#[tokio::test]
async fn a_start_refuses_flags_on_a_segment_store_as_a_reload_does() {
    let cases = [
        (
            "flag files",
            "  sources: [{connection: store, key: a.yaml}]\n",
            "flags.sources",
        ),
        (
            "segments files",
            "  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: store, key: s.yaml}]\n",
            "flags.segments",
        ),
    ];
    for (name, flags, setting) in cases {
        let text = format!(
            "version: 2\nconnections:\n  fs: {{type: file, path: data}}\n  store: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\nflags:\n{flags}"
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&text).unwrap();
        let started = Box::pin(from_bootstrap(&bootstrap, &|_| None)).await;
        assert!(
            matches!(
                &started,
                Err(semaffore::wire::WireError::SourceNotBuilt(connection)) if connection == "store"
            ),
            "{name}: the start: {:?}",
            started.err()
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, &text).unwrap();
        let reread = read_again(&path, &Overrides::default(), &bootstrap, &|_| None).await;
        assert!(
            matches!(
                &reread,
                Err(semaffore::app::RunError::Config(ConfigError::Invalid { path, .. }))
                    if path == setting
            ),
            "{name}: the reload: {reread:?}"
        );
    }
}

/// Go compares the `client` block as a map: a file that only writes its keys in another order asks for no restart.
#[tokio::test]
async fn a_reload_with_the_client_keys_in_another_order_is_unchanged() {
    let text = |block: &str| {
        format!(
            "version: 2\nconnections:\n  fs: {{type: file, path: data}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"], client: {{{block}}}}}\nflags:\n  sources: [{{connection: fs, key: a.yaml}}]\n"
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bootstrap.yaml");
    std::fs::write(&path, text("alwaysRESP2: true, clientName: a")).unwrap();
    let running =
        semaffore_testhelpers::bootstrap(&text("clientName: a, alwaysRESP2: true")).unwrap();
    let got = read_again(&path, &Overrides::default(), &running, &|_| None).await;
    assert!(
        matches!(
            got.as_ref().map(|read| &read.outcome),
            Ok(Outcome::Unchanged)
        ),
        "{got:?}"
    );
}

/// (name, the server block read again, what waits for a restart). semaphore compares the blocks after its defaults,
/// which fill the cap and the reconnect window alone; a stream that is absent and one that is not enabled are the same.
const SETTING_CASES: [(&str, &str, &[&str]); 18] = [
    (
        "a stream turned on",
        "  streams: {sse: {enabled: true}}\n",
        &["server.streams"],
    ),
    (
        "the share of a key written out",
        "  streams: {maxConnectionsPerKey: 5000}\n",
        &["server.streams"],
    ),
    (
        "the event limit written out",
        "  collector: {maxEvents: 20000}\n",
        &["server.collector"],
    ),
    (
        "a bound written out",
        "  inProcessEvaluation: {maxInlinedFlagBytes: 256KiB}\n",
        &["server.inProcessEvaluation"],
    ),
    (
        "an empty list of origins written out",
        "  streams: {allowedOrigins: []}\n",
        &["server.streams"],
    ),
    (
        "a null list of origins",
        "  streams: {allowedOrigins: ~}\n",
        &[],
    ),
    (
        "an empty event stream URL",
        "  streams: {sse: {publicUrl: \"\"}}\n",
        &[],
    ),
    (
        "no inactivity delay written out",
        "  streams: {sse: {inactivityDelaySec: 0}}\n",
        &[],
    ),
    (
        "streams that are off written out",
        "  streams: {sse: {enabled: false}, websocket: {enabled: false}}\n",
        &[],
    ),
    (
        "an empty and a null stream",
        "  streams: {sse: {}, websocket: ~}\n",
        &[],
    ),
    (
        "defaults written out",
        "  streams: {maxConnections: 10000, reconnectMin: 1s, reconnectMax: 15s}\n  collector: {}\n  inProcessEvaluation: false\n",
        &[],
    ),
    ("an empty object is off", "  inProcessEvaluation: {}\n", &[]),
    (
        "the other stream turned on",
        "  streams: {websocket: {enabled: true}}\n",
        &["server.streams"],
    ),
    (
        "a cap",
        "  streams: {maxConnections: 7}\n",
        &["server.streams"],
    ),
    (
        "event stream",
        "  streams: {sse: {inactivityDelaySec: 5}}\n",
        &["server.streams"],
    ),
    (
        "in process",
        "  inProcessEvaluation: true\n",
        &["server.inProcessEvaluation"],
    ),
    (
        "bounds",
        "  inProcessEvaluation: {maxInlinedFlagBytes: 1MiB}\n",
        &["server.inProcessEvaluation"],
    ),
    (
        "collector",
        "  collector: {maxEvents: 5}\n",
        &["server.collector"],
    ),
];

/// semaphore `pendingRestart`: the settings of streams, in-process evaluation and the collector wait for a restart.
/// The defaults written out are no change.
#[tokio::test]
async fn a_changed_stream_setting_waits_for_a_restart() {
    for (name, server, want) in SETTING_CASES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, format!("{RUNNING}server:\n{server}")).unwrap();
        let running = semaffore_testhelpers::bootstrap(RUNNING).unwrap();
        let got = read_again(&path, &Overrides::default(), &running, &|_| None)
            .await
            .unwrap();
        let want = if want.is_empty() {
            Outcome::Unchanged
        } else {
            Outcome::NeedsRestart(want.to_vec())
        };
        assert_eq!(got.outcome, want, "{name}");
    }
}
