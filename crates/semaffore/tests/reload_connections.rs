//! A reload cannot add a connection, whichever block names it.

use semaffore::reload::{Outcome, read_again};
use semaffore_config::{ConfigError, Overrides};

const RUNNING: &str = "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: valkey, addresses: [\"127.0.0.1:1\"]}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";

#[tokio::test]
async fn a_reload_that_names_a_new_connection_is_refused() {
    struct Case {
        name: &'static str,
        next: &'static str,
        want_refused: bool,
    }
    let cases = [
        Case {
            name: "the same file",
            next: RUNNING,
            want_refused: false,
        },
        Case {
            name: "a new connection used by the flag sources",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: more, key: a.yaml}]\n",
            want_refused: true,
        },
        Case {
            name: "a new connection used only by the segments of the default flag set",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: more, key: s.yaml}]\n",
            want_refused: true,
        },
        Case {
            name: "flags on a connection that runs as a segment store",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: store, key: a.yaml}]\n",
            want_refused: true,
        },
        Case {
            name: "segments on a connection that runs as a segment store",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\n  store: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: store, key: s.yaml}]\n",
            want_refused: true,
        },
        Case {
            name: "segments on a connection that runs",
            next: "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: fs, key: s.yaml}]\n",
            want_refused: false,
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, case.next).unwrap();
        let running = semaffore_testhelpers::bootstrap(RUNNING).unwrap();
        let got = read_again(&path, &Overrides::default(), &running, &|_| None).await;
        let refused = matches!(
            &got,
            Err(semaffore::app::RunError::Config(ConfigError::Invalid { path, .. })) if path == "flagSets.sources"
        );
        assert_eq!(refused, case.want_refused, "{}: {got:?}", case.name);
        if !case.want_refused {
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
