//! The sync settings of the flag sources: the bounds of `flagSets` and `server.configSync.minInterval`, and the rules
//! of the sources, as semaphore's validation has them (`validate_refs.go`, `server_settings.go`).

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

#[test]
fn rows() {
    // (name, flagSets lines, server lines, the path the refusal names, or None when the file loads)
    let rows: Vec<(&str, String, &str, Option<&str>)> = vec![
        ("defaults", with(""), "  hideBanner: true", None),
        ("poll 1s", with("  pollInterval: 1s\n"), "  hideBanner: true", None),
        ("poll under 1s", with("  pollInterval: 500ms\n"), "  hideBanner: true", Some("flagSets.pollInterval")),
        ("jitter zero", with("  jitter: 0\n"), "  hideBanner: true", None),
        ("jitter one", with("  jitter: 1\n"), "  hideBanner: true", Some("flagSets.jitter")),
        ("jitter negative", with("  jitter: -0.1\n"), "  hideBanner: true", Some("flagSets.jitter")),
        ("max objects zero", with("  maxObjects: 0\n"), "  hideBanner: true", Some("flagSets.maxObjects")),
        ("no sources", "  pollInterval: 1m\n  sources: []\n".to_owned(), "  hideBanner: true", Some("flagSets.sources")),
        ("min 1s", with(""), "  configSync:\n    minInterval: 1s", None),
        ("min 2s", with(""), "  configSync:\n    minInterval: 2s", None),
        ("min under 1s", with(""), "  configSync:\n    minInterval: 500ms", Some("server.configSync.minInterval")),
        ("min over 2s", with(""), "  configSync:\n    minInterval: 3s", Some("server.configSync.minInterval")),
        (
            "min over the poll",
            with("  pollInterval: 1s\n"),
            "  configSync:\n    minInterval: 2s",
            Some("server.configSync.minInterval"),
        ),
        (
            "no bucket",
            "  sources:\n    - connection: empty\n".to_owned(),
            "  hideBanner: true",
            Some("flagSets.sources[0].connection"),
        ),
        (
            "key on s3",
            "  sources:\n    - connection: store\n      key: a.yaml\n".to_owned(),
            "  hideBanner: true",
            Some("flagSets.sources[0].key"),
        ),
        (
            "prefix with a slash",
            "  sources:\n    - connection: store\n      prefix: /sets\n".to_owned(),
            "  hideBanner: true",
            Some("flagSets.sources[0].prefix"),
        ),
        (
            "prefix with dots",
            "  sources:\n    - connection: disk\n      prefix: ../sets\n".to_owned(),
            "  hideBanner: true",
            Some("flagSets.sources[0].prefix"),
        ),
        (
            "same source twice",
            "  sources:\n    - connection: store\n      prefix: a/\n    - connection: store\n      prefix: a/\n".to_owned(),
            "  hideBanner: true",
            Some("flagSets.sources[1]"),
        ),
    ];
    for (name, flag_sets, server, refused) in rows {
        let outcome = semaffore_testhelpers::bootstrap(&document(&flag_sets, server));
        match (refused, outcome) {
            (None, Ok(_)) => {}
            (Some(path), Err(ConfigError::Invalid { path: got, .. })) => {
                assert_eq!(got, path, "{name}");
            }
            (want, got) => panic!("{name}: wanted {want:?}, got {got:?}"),
        }
    }
}

/// Port of semaphore's `redisPlace` rows (`validate_refs.go`) and the text of the `minInterval` bound
/// (`server_settings.go`: `configSync`), and its collecting of every failure (`v.failf`, `errors.Join`).
#[test]
fn messages() {
    let valkey = |sources: &str, server: &str| {
        format!(
            "version: 2\nconnections:\n  cache:\n    type: valkey\n    addresses:\n      - 'localhost:6379'\nflagSets:\n  pollInterval: 1m\n  sources:\n{sources}\nserver:\n{server}\n"
        )
    };
    let long = "k".repeat(1025);
    let limit = "k".repeat(1024);
    let rows: Vec<(&str, String, Vec<&str>)> = vec![
        (
            "key at the bound",
            valkey(
                &format!(
                    "    - connection: cache\n      key: {}.yaml\n",
                    limit.get(..1019).unwrap()
                ),
                "  hideBanner: true",
            ),
            vec![],
        ),
        (
            "key over the bound",
            valkey(
                &format!("    - connection: cache\n      key: {long}.yaml\n"),
                "  hideBanner: true",
            ),
            vec![
                "flagSets.sources[0].key: expected a redis key of at most 1024 bytes and without a control character",
            ],
        ),
        (
            "key and prefix, and the key is not a file name",
            valkey(
                "    - connection: cache\n      key: /bad.txt\n      prefix: a/\n",
                "  hideBanner: true",
            ),
            vec![
                "flagSets.sources[0]: set key or prefix, not both",
                "flagSets.sources[0].key: expected a flag set file: .yaml, .yml or .json",
                "flagSets.sources[0].key: expected a key without a leading slash and without ..",
            ],
        ),
        (
            "prefix over the bound",
            valkey(
                &format!("    - connection: cache\n      prefix: {long}\n"),
                "  hideBanner: true",
            ),
            vec![
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
            ],
        ),
        (
            "prefix with a control character",
            valkey(
                "    - connection: cache\n      prefix: \"a\\tb\"\n",
                "  hideBanner: true",
            ),
            vec![
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
            ],
        ),
        (
            "min over the poll names it",
            valkey(
                "    - connection: cache\n      prefix: a/\n",
                "  configSync:\n    minInterval: 2s",
            )
            .replace("pollInterval: 1m", "pollInterval: 1s"),
            vec!["server.configSync.minInterval: expected at most flagSets.pollInterval (1s)"],
        ),
        (
            "every failure, in order",
            valkey(
                "    - connection: cache\n      prefix: \"a\\tb\"\n    - connection: cache\n      prefix: \"a\\tb\"\n",
                "  configSync:\n    minInterval: 3s",
            ),
            vec![
                "flagSets.sources[0].prefix: expected a redis key of at most 1024 bytes and without a control character",
                "flagSets.sources[1].prefix: expected a redis key of at most 1024 bytes and without a control character",
                "flagSets.sources[1]: same connection and prefix as flagSets.sources[0]",
                "server.configSync.minInterval: expected at most 2s, the longest a request waits for a check",
            ],
        ),
    ];
    for (name, text, want) in rows {
        let got = semaffore_testhelpers::bootstrap(&text)
            .err()
            .map(|e| e.to_string());
        assert_eq!(got.unwrap_or_default(), want.join("\n"), "{name}");
    }
}
