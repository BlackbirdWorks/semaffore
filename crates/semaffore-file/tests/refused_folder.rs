//! A folder that the relay may search but not list, under a request limit: the listing is asked for once in a round.

#![cfg(test)]

use semaffore_testhelpers::limited;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::source::Source;
use semaffore_core::state::{Registry, Status};
use semaffore_file::FileSource;

/// Seconds that the test moves.
#[derive(Clone, Default)]
struct Clock(Arc<AtomicU64>);

impl Elapsed for Clock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

fn put(root: &Path, key: &str, body: &str) {
    let path = root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
}

fn flag(name: &str) -> String {
    format!("{name}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n")
}

fn set(name: &str, keys: &[&str]) -> String {
    let entries = keys
        .iter()
        .map(|k| format!("  - {{key: {k}}}\n"))
        .collect::<Vec<_>>()
        .concat();
    format!("apiKeys: [key-{name}]\nflags:\n{entries}")
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Passes a second apart until `want` flags are served, at most 30: the flags served then.
async fn passes(
    loader: &mut semaffore_testhelpers::Steps,
    clock: &Clock,
    registry: &Registry,
    want: usize,
) -> usize {
    let flags = || {
        registry
            .load()
            .sets()
            .map(|set| set.flags.len())
            .sum::<usize>()
    };
    for _ in 0..30 {
        loader.pass().await;
        clock.0.fetch_add(1, Ordering::SeqCst);
        if flags() == want {
            break;
        }
    }
    flags()
}

#[tokio::test]
async fn a_folder_that_can_not_be_listed_does_not_hold_the_round() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(root, "team/a.yaml", &flag("a"));
    put(root, "team/b.yaml", &flag("b"));
    put(root, "good/g.yaml", &flag("g"));
    put(
        root,
        "sets/a.yaml",
        &set("a", &["team/a.yaml", "team/b.yaml"]),
    );
    put(root, "sets/z.yaml", &set("z", &["good/g.yaml"]));
    mode(&root.join("team"), 0o000);
    // the super user lists it all the same: nothing is refused to it
    if std::fs::read_dir(root.join("team")).is_ok() {
        mode(&root.join("team"), 0o700);
        return;
    }

    let clock = Clock::default();
    let source: Arc<dyn Source> = Arc::new(limited(FileSource::new(root), 1, clock.clone()));
    let registry = Arc::new(Registry::new());
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::new(Status::new()),
    ));
    assert_eq!(
        passes(&mut loader, &clock, &registry, 1).await,
        1,
        "the files behind the refused listing are read"
    );

    put(root, "good/h.yaml", &flag("h"));
    put(
        root,
        "sets/z.yaml",
        &set("z", &["good/g.yaml", "good/h.yaml"]),
    );
    assert_eq!(
        passes(&mut loader, &clock, &registry, 2).await,
        2,
        "the next round sees the change"
    );
    mode(&root.join("team"), 0o700);
}
