//! The sync settings of the flag sources: the bounds of `flagSets` and `server.configSync.minInterval`, and the rules
//! of the sources, as semaphore's validation has them (`validate_refs.go`, `server_settings.go`).

use rstest::rstest;
use semaffore_config::ConfigError;

fn document(flag_sets: &str, server: &str) -> String {
    format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    region: us-east-1\n    bucket: flags\n  empty:\n    type: s3\n    region: us-east-1\n  disk:\n    type: file\n    path: sets\nflagSets:\n{flag_sets}\nserver:\n{server}\n"
    )
}

const SOURCE: &str = "  sources:\n    - connection: store\n      prefix: sets/\n";

fn with(extra: &str) -> String {
    format!("{extra}{SOURCE}")
}

/// `flag_sets` and `server` are the lines of the two blocks; `refused` is the path the refusal names, or `None` when the
/// file loads.
#[rstest]
#[case::defaults(with(""), "  hideBanner: true", None)]
#[case::poll_1s(with("  pollInterval: 1s\n"), "  hideBanner: true", None)]
#[case::poll_under_1s(
    with("  pollInterval: 500ms\n"),
    "  hideBanner: true",
    Some("flagSets.pollInterval")
)]
#[case::jitter_zero(with("  jitter: 0\n"), "  hideBanner: true", None)]
#[case::jitter_one(with("  jitter: 1\n"), "  hideBanner: true", Some("flagSets.jitter"))]
#[case::jitter_negative(
    with("  jitter: -0.1\n"),
    "  hideBanner: true",
    Some("flagSets.jitter")
)]
#[case::max_objects_zero(
    with("  maxObjects: 0\n"),
    "  hideBanner: true",
    Some("flagSets.maxObjects")
)]
#[case::no_sources("  pollInterval: 1m\n  sources: []\n".to_owned(), "  hideBanner: true", Some("flagSets.sources"))]
#[case::min_1s(with(""), "  configSync:\n    minInterval: 1s", None)]
#[case::min_2s(with(""), "  configSync:\n    minInterval: 2s", None)]
#[case::min_under_1s(
    with(""),
    "  configSync:\n    minInterval: 500ms",
    Some("server.configSync.minInterval")
)]
#[case::min_over_2s(
    with(""),
    "  configSync:\n    minInterval: 3s",
    Some("server.configSync.minInterval")
)]
#[case::min_over_the_poll(
    with("  pollInterval: 1s\n"),
    "  configSync:\n    minInterval: 2s",
    Some("server.configSync.minInterval")
)]
#[case::no_bucket("  sources:\n    - connection: empty\n".to_owned(), "  hideBanner: true", Some("flagSets.sources[0].connection"))]
#[case::key_on_s3("  sources:\n    - connection: store\n      key: a.yaml\n".to_owned(), "  hideBanner: true", Some("flagSets.sources[0].key"))]
#[case::prefix_with_a_slash("  sources:\n    - connection: store\n      prefix: /sets\n".to_owned(), "  hideBanner: true", Some("flagSets.sources[0].prefix"))]
#[case::prefix_with_dots("  sources:\n    - connection: disk\n      prefix: ../sets\n".to_owned(), "  hideBanner: true", Some("flagSets.sources[0].prefix"))]
#[case::same_source_twice("  sources:\n    - connection: store\n      prefix: a/\n    - connection: store\n      prefix: a/\n".to_owned(), "  hideBanner: true", Some("flagSets.sources[1]"))]
fn rows(#[case] flag_sets: String, #[case] server: &str, #[case] refused: Option<&str>) {
    let outcome = semaffore_testhelpers::bootstrap(&document(&flag_sets, server));
    match (refused, outcome) {
        (None, Ok(_)) => {}
        (Some(path), Err(ConfigError::Invalid { path: got, .. })) => {
            assert_eq!(got, path);
        }
        (want, got) => panic!("wanted {want:?}, got {got:?}"),
    }
}

fn valkey(sources: &str, server: &str) -> String {
    format!(
        "version: 2\nconnections:\n  cache:\n    type: valkey\n    addresses:\n      - 'localhost:6379'\nflagSets:\n  pollInterval: 1m\n  sources:\n{sources}\nserver:\n{server}\n"
    )
}

/// A source with a key that ends in `.yaml` after `stem` letters.
fn key_of(stem: usize) -> String {
    valkey(
        &format!(
            "    - connection: cache\n      key: {}.yaml\n",
            "k".repeat(stem)
        ),
        "  hideBanner: true",
    )
}

fn long_prefix() -> String {
    valkey(
        &format!(
            "    - connection: cache\n      prefix: {}\n",
            "k".repeat(1025)
        ),
        "  hideBanner: true",
    )
}

/// Port of semaphore's `redisPlace` rows (`validate_refs.go`) and the text of the `minInterval` bound
/// (`server_settings.go`: `configSync`), and its collecting of every failure (`v.failf`, `errors.Join`).
#[rstest]
#[case::key_at_the_bound(key_of(1019), &[])]
#[case::key_over_the_bound(key_of(1025), &[
                "flagSets.sources[0].key: expected a redis key of at most 1024 bytes and without a control character",
            ])]
#[case::key_and_prefix_and_the_key_is_not_a_file_name(valkey(
                "    - connection: cache\n      key: /bad.txt\n      prefix: a/\n",
                "  hideBanner: true",
            ), &[
                "flagSets.sources[0]: set key or prefix, not both",
                "flagSets.sources[0].key: expected a flag set file: .yaml, .yml or .json",
                "flagSets.sources[0].key: expected a key without a leading slash and without ..",
            ])]
#[case::prefix_over_the_bound(long_prefix(), &[
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
            ])]
#[case::prefix_with_a_control_character(valkey(
                "    - connection: cache\n      prefix: \"a\\tb\"\n",
                "  hideBanner: true",
            ), &[
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
            ])]
#[case::min_over_the_poll_names_it(valkey(
                "    - connection: cache\n      prefix: a/\n",
                "  configSync:\n    minInterval: 2s",
            )
            .replace("pollInterval: 1m", "pollInterval: 1s"), &["server.configSync.minInterval: expected at most flagSets.pollInterval (1s)"])]
#[case::every_failure_in_order(valkey(
                "    - connection: cache\n      prefix: \"a\\tb\"\n    - connection: cache\n      prefix: \"a\\tb\"\n",
                "  configSync:\n    minInterval: 3s",
            ), &[
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
                "flagSets.sources[1].prefix: expected a redis key of at most 1024 bytes and without a control character",
                "flagSets.sources[1]: same connection and prefix as flagSets.sources[0]",
                "server.configSync.minInterval: expected at most 2s, the longest a request waits for a check",
            ])]
fn messages(#[case] text: String, #[case] want: &[&str]) {
    let got = semaffore_testhelpers::bootstrap(&text)
        .err()
        .map(|e| e.to_string());
    assert_eq!(got.unwrap_or_default(), want.join("\n"));
}
