//! The functions of `wire`, each called on a bootstrap file of its own.

use std::path::Path;

use semaffore::wire::WireError;
use semaffore_config::Bootstrap;

/// A bootstrap file with one `file` connection at `root`, and `extra` after it.
fn bootstrap_at(root: &Path, extra: &str) -> Bootstrap {
    let text = format!(
        "version: 2\nconnections:\n  one: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: flagsets/}}\n{extra}",
        root.display()
    );
    semaffore_testhelpers::bootstrap(&text).unwrap()
}

/// The variant of an error and what it names.
fn variant(error: &WireError) -> String {
    match error {
        WireError::NoRoot(connection) => format!("NoRoot {connection}"),
        WireError::AdminKey(position) => format!("AdminKey {position}"),
        WireError::S3(_) => "S3".to_owned(),
        _ => format!("another variant: {error}"),
    }
}

mod admin_keys {
    use super::{Path, bootstrap_at, variant};
    use rstest::rstest;
    use semaffore::wire;
    use semaffore_testhelpers::word_of;

    /// Each position holds a key as written (`plain`) or a reference to a variable.
    #[rstest]
    #[case::no_key("auth: {adminKeys: []}\n", Ok(vec![]))]
    #[case::plain_and_referenced_keys(
        "auth: {adminKeys: [PLAIN, {fromEnv: SET}]}\n",
        Ok(vec!["plain", "resolved"])
    )]
    #[case::an_unreadable_reference_names_its_position(
        "auth: {adminKeys: [PLAIN, {fromEnv: UNSET}]}\n",
        Err("AdminKey 1")
    )]
    #[tokio::test]
    async fn table(#[case] auth: &str, #[case] want: Result<Vec<&str>, &str>) {
        let value = |of: &str| String::from_utf8(word_of(of).into_bytes()).unwrap();
        let text = auth.replace("PLAIN", &value("a plain key"));
        let bootstrap = bootstrap_at(Path::new("."), &text);
        let resolved = value("a resolved key");
        let var = move |name: &str| (name == "SET").then(|| resolved.clone());
        let got = wire::admin_keys(&bootstrap, &var).await;
        let got = got.map_err(|error| variant(&error));
        let want = want.map_err(str::to_owned).map(|keys| {
            keys.iter()
                .map(|key| semaffore_config::ApiKey::from(value(&format!("a {key} key"))))
                .collect::<Vec<_>>()
        });
        assert_eq!(got, want);
    }
}

mod offline_rules {
    use super::variant;
    use rstest::rstest;
    use semaffore::wire;

    #[rstest]
    #[case::a_file_that_breaks_no_rule("", Ok(()))]
    #[case::an_s3_client_that_cannot_be_built(", client: {retryMode: legacy}", Err("S3"))]
    #[tokio::test]
    async fn table(#[case] client: &str, #[case] want: Result<(), &str>) {
        let text = format!(
            "version: 2\nconnections:\n  one: {{type: s3, region: r, bucket: b{client}}}\nflags: {{sources: [{{connection: one, key: a.json}}]}}\n"
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&text).unwrap();
        let got = wire::offline_rules(&bootstrap).await;
        assert_eq!(
            got.map_err(|error| variant(&error)),
            want.map_err(str::to_owned)
        );
    }
}

mod check_roots {
    use super::{bootstrap_at, variant};
    use rstest::rstest;
    use semaffore::wire;

    #[rstest]
    #[case::a_directory(".", Ok(()))]
    #[case::a_root_that_is_not_there("absent", Err("NoRoot one"))]
    #[case::a_root_that_is_a_file("plain", Err("NoRoot one"))]
    #[tokio::test]
    async fn table(#[case] root: &str, #[case] want: Result<(), &str>) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("plain"), "x").unwrap();
        let bootstrap = bootstrap_at(&dir.path().join(root), "");
        let got = wire::check_roots(&bootstrap).await;
        assert_eq!(
            got.map_err(|error| variant(&error)),
            want.map_err(str::to_owned)
        );
    }
}

mod from_bootstrap {
    use std::time::Duration;

    use super::{Path, bootstrap_at};
    use rstest::rstest;
    use semaffore::wire;

    /// The bounds of the start and of the shutdown, the drain delay and the addresses.
    type Made = (u64, u64, u64, String, Option<String>);

    #[rstest]
    #[case::the_defaults("", (60, 0, 15, ":1031", None))]
    #[case::the_bounds_of_the_file(
        "startTimeout: 5s\nserver: {shutdown: {drainDelay: 2s, timeout: 7s}}\n",
        (5, 2, 7, ":1031", None)
    )]
    #[case::the_listeners_of_the_file(
        "server:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1\"}\n    - {name: ops, role: ops, address: \"127.0.0.1:2\"}\n",
        (60, 0, 15, "127.0.0.1:1", Some("127.0.0.1:2"))
    )]
    #[tokio::test]
    async fn table(#[case] extra: &str, #[case] want: (u64, u64, u64, &str, Option<&str>)) {
        let bootstrap = bootstrap_at(Path::new("."), extra);
        let parts = wire::from_bootstrap(&bootstrap, &|_| None, None)
            .await
            .unwrap();
        let secs = |time: Duration| time.as_secs();
        let got: Made = (
            secs(parts.start_timeout),
            secs(parts.drain_delay),
            secs(parts.shutdown_timeout),
            parts.address,
            parts.ops_address,
        );
        let want: Made = (
            want.0,
            want.1,
            want.2,
            want.3.to_owned(),
            want.4.map(str::to_owned),
        );
        assert_eq!(got, want);
    }
}

mod with_cache {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    use super::bootstrap_at;
    use rstest::rstest;
    use semaffore::wire;
    use semaffore_core::{Registry, Spread, Status, TimerWaiter, Waiter};
    use semaffore_loader::{Loader, Schedule, run_lanes};
    use semaffore_testhelpers::{test_timeout, wait_until, write_file};

    fn files_in(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    /// A loader saves what it serves into the directory it is given; with none it has no cache.
    #[rstest]
    #[case::a_cache_directory_is_written(true, true)]
    #[case::no_cache_directory_attaches_none(false, false)]
    #[tokio::test]
    async fn table(#[case] named: bool, #[case] want: bool) {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        write_file(
            root.path(),
            "flagsets/a.yaml",
            "public: true\nflags:\n  f:\n    variations: {a: 1}\n    defaultRule: {variation: a}\n",
        );
        let bootstrap = bootstrap_at(root.path(), "");
        let parts = wire::from_bootstrap(&bootstrap, &|_| None, None)
            .await
            .unwrap();
        let status = Arc::new(Status::new());
        let registry = Arc::new(Registry::default());
        let loader = Loader::new(parts.loader, parts.sources, registry, Arc::clone(&status));
        let dir = named.then(|| cache.path().display().to_string());
        let loader = wire::with_cache(loader, dir);
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
        let schedule = Schedule {
            settings: parts.poll,
            waits: (Arc::clone(&waiter), waiter),
            spread: Spread::new(1),
        };
        let running = tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
        let mut passes = status.subscribe();
        tokio::time::timeout(test_timeout(), passes.wait_for(|passes| *passes >= 1))
            .await
            .unwrap()
            .unwrap();
        // what `/info` tells of the cache: a loader without one is told apart here, and a missing one fails at once
        assert_eq!(status.cache_state().enabled, want, "a cache is attached");
        if want {
            let saved = wait_until(Duration::from_millis(1), async || {
                files_in(cache.path()) > 0
            });
            assert!(saved.await, "nothing was saved");
        }
        stop.cancel();
        tokio::time::timeout(test_timeout(), running)
            .await
            .unwrap()
            .unwrap();
    }
}
