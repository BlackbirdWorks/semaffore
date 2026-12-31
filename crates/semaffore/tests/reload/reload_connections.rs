//! A reload cannot add a connection, whichever block names it.

use crate::from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore::reload::{Outcome, read_again};
use semaffore_config::{ConfigError, Overrides};

const RUNNING: &str = "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  db: {type: redis}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";

mod read_again {
    use super::{ConfigError, Outcome, Overrides, RUNNING, read_again, rstest};

    // `want_refused` is the setting the refusal names, none when the reload is taken
    #[rstest]
    #[case::the_same_file(RUNNING, None)]
    #[case::a_new_connection_used_by_the_flag_sources(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: more, key: a.yaml}]\n",
        Some("flags.sources")
    )]
    #[case::a_new_connection_used_only_by_the_segments_of_the_default_flag_set(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: more, key: s.yaml}]\n",
        Some("flags.segments")
    )]
    #[case::flags_on_a_connection_that_runs_as_a_segment_store(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: store, key: a.yaml}]\n",
        Some("flags.sources")
    )]
    #[case::segments_on_a_connection_that_runs_as_a_segment_store(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: store, key: s.yaml}]\n",
        Some("flags.segments")
    )]
    #[case::flags_on_a_connection_that_started_with_a_type_with_no_adapter(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  db: {type: file, path: other}\nflags:\n  sources: [{connection: db, key: a.yaml}]\n",
        Some("flags.sources")
    )]
    #[case::flag_sets_on_a_connection_that_started_with_a_type_with_no_adapter(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  db: {type: file, path: other}\nflagSets:\n  sources: [{connection: db, prefix: sets/}]\n",
        Some("flagSets.sources")
    )]
    #[case::segments_on_a_connection_that_runs(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: fs, key: s.yaml}]\n",
        None
    )]
    #[case::a_new_connection_used_by_the_flag_sets(
        "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflagSets:\n  sources: [{connection: more, prefix: sets/}]\n",
        Some("flagSets.sources")
    )]
    #[tokio::test]
    async fn a_reload_that_names_a_new_connection_is_refused(
        #[case] next: &str,
        #[case] want_refused: Option<&str>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, next).unwrap();
        let running = semaffore_testhelpers::bootstrap(RUNNING).unwrap();
        let got = read_again(&path, &Overrides::default(), &running, &|_| None).await;
        let refused = match &got {
            Err(semaffore::app::RunError::Config(ConfigError::Invalid { path, .. })) => {
                Some(path.as_str())
            }
            _ => None,
        };
        assert_eq!(refused, want_refused, "{got:?}");
        if want_refused.is_none() {
            assert!(
                matches!(
                    got.as_ref().map(|read| &read.outcome),
                    Ok(Outcome::Unchanged | Outcome::NeedsRestart(_))
                ),
                "{got:?}"
            );
        }
    }
}

/// What a reload refuses for a connection that runs without a flag source, the start refuses too.
#[rstest]
#[case::flag_files("  sources: [{connection: store, key: a.yaml}]\n", "flags.sources")]
#[case::segments_files(
    "  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: store, key: s.yaml}]\n",
    "flags.segments"
)]
#[tokio::test]
async fn a_start_refuses_flags_on_a_segment_store_as_a_reload_does(
    #[case] flags: &str,
    #[case] setting: &str,
) {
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
        "the start: {:?}",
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
        "the reload: {reread:?}"
    );
}

/// Go compares the `client` block as a map: a file that only writes its keys in another order asks for no restart.
#[rstest]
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

/// semaphore `pendingRestart`: the settings of streams, in-process evaluation and the collector wait for a restart.
/// The defaults written out are no change. semaphore compares the blocks after its defaults, which fill the cap and the
/// reconnect window alone; a stream that is absent and one that is not enabled are the same.
#[rstest]
#[case::a_stream_turned_on("  streams: {sse: {enabled: true}}\n", &["server.streams"])]
#[case::the_share_of_a_key_written_out("  streams: {maxConnectionsPerKey: 5000}\n", &["server.streams"])]
#[case::the_event_limit_written_out("  collector: {maxEvents: 20000}\n", &["server.collector"])]
#[case::a_bound_written_out("  inProcessEvaluation: {maxInlinedFlagBytes: 256KiB}\n", &["server.inProcessEvaluation"])]
#[case::an_empty_list_of_origins_written_out("  streams: {allowedOrigins: []}\n", &["server.streams"])]
#[case::a_null_list_of_origins("  streams: {allowedOrigins: ~}\n", &[])]
#[case::an_empty_event_stream_url("  streams: {sse: {publicUrl: \"\"}}\n", &[])]
#[case::no_inactivity_delay_written_out("  streams: {sse: {inactivityDelaySec: 0}}\n", &[])]
#[case::streams_that_are_off_written_out("  streams: {sse: {enabled: false}, websocket: {enabled: false}}\n", &[])]
#[case::an_empty_and_a_null_stream("  streams: {sse: {}, websocket: ~}\n", &[])]
#[case::defaults_written_out("  streams: {maxConnections: 10000, reconnectMin: 1s, reconnectMax: 15s}\n  collector: {}\n  inProcessEvaluation: false\n", &[])]
#[case::an_empty_object_is_off("  inProcessEvaluation: {}\n", &[])]
#[case::the_other_stream_turned_on("  streams: {websocket: {enabled: true}}\n", &["server.streams"])]
#[case::a_cap("  streams: {maxConnections: 7}\n", &["server.streams"])]
#[case::event_stream("  streams: {sse: {inactivityDelaySec: 5}}\n", &["server.streams"])]
#[case::in_process("  inProcessEvaluation: true\n", &["server.inProcessEvaluation"])]
#[case::bounds("  inProcessEvaluation: {maxInlinedFlagBytes: 1MiB}\n", &["server.inProcessEvaluation"])]
#[case::collector("  collector: {maxEvents: 5}\n", &["server.collector"])]
#[tokio::test]
async fn a_changed_stream_setting_waits_for_a_restart(
    #[case] server: &str,
    #[case] want: &[&'static str],
) {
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
    assert_eq!(got.outcome, want);
}
