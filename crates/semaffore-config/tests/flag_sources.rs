//! The sync settings of the flag sources: the bounds of `flagSets` and `server.configSync.minInterval`, and the rules
//! of the sources, as semaphore's validation has them (`validate_refs.go`, `server_settings.go`).

use semaffore_config::{Bootstrap, ConfigError};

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
        let outcome = Bootstrap::from_yaml(&document(&flag_sets, server));
        match (refused, outcome) {
            (None, Ok(_)) => {}
            (Some(path), Err(ConfigError::Invalid { path: got, .. })) => {
                assert_eq!(got, path, "{name}");
            }
            (want, got) => panic!("{name}: wanted {want:?}, got {got:?}"),
        }
    }
}
