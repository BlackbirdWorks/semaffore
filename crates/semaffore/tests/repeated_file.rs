//! A flag file that two entries of a flag set name counts once, at its first place (semaphore `Consumer.add`).

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Loader, Registry, Status};
use semaffore_testhelpers::write_file;

/// Where the flag set is defined.
#[derive(Clone, Copy)]
enum Defined {
    SetFile,
    Block,
}

/// A flag file whose one flag answers with `variation`.
fn flags(variation: &str) -> String {
    format!(
        "banner:\n  variations: {{{variation}: {variation}}}\n  defaultRule: {{variation: {variation}}}\n"
    )
}

/// The variations of the flag `banner` that a relay over these entries serves.
async fn served(defined: Defined, entries: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    write_file(dir.path(), "flags/a.yaml", &flags("a"));
    write_file(dir.path(), "flags/b.yaml", &flags("b"));
    write_file(other.path(), "flags/a.yaml", &flags("other"));
    let definition = match defined {
        Defined::SetFile => {
            let set = format!("name: shop\npublic: true\nflags: {entries}\n");
            write_file(dir.path(), "sets/shop.yaml", &set);
            "flagSets:\n  sources: [{connection: c, prefix: sets/}]\n".to_owned()
        }
        Defined::Block => format!("flags: {{sources: {entries}}}\n"),
    };
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: {}}}\n  d: {{type: file, path: {}}}\n{definition}server:\n  listeners: [{{name: api, address: \"127.0.0.1:{port}\"}}]\n",
        dir.path().display(),
        other.path().display()
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None).await.unwrap();
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::new(Status::new()),
    );
    semaffore_testhelpers::Steps::new(loader).pass().await;
    let snapshot = registry.load();
    let set = snapshot.sets().next().unwrap();
    format!("{:?}", set.flags["banner"].flag().variations())
}

#[rstest]
#[case::control_each_file_once(
    "[{connection: c, key: flags/a.yaml}, {connection: c, key: flags/b.yaml}]",
    "b"
)]
#[case::a_folder_then_a_file_of_it(
    "[{connection: c, prefix: flags/}, {connection: c, key: flags/a.yaml}]",
    "b"
)]
#[case::a_file_then_its_folder(
    "[{connection: c, key: flags/b.yaml}, {connection: c, prefix: flags/}]",
    "a"
)]
#[case::the_same_key_twice(
    "[{connection: c, key: flags/a.yaml}, {connection: c, key: flags/b.yaml}, {connection: c, key: flags/a.yaml}]",
    "b"
)]
#[case::the_same_key_of_two_connections_is_two_files(
    "[{connection: c, key: flags/a.yaml}, {connection: c, key: flags/b.yaml}, {connection: d, key: flags/a.yaml}]",
    "other"
)]
#[tokio::test]
async fn a_repeated_flag_file_counts_at_its_first_place(
    #[values(Defined::SetFile, Defined::Block)] defined: Defined,
    #[case] entries: &str,
    #[case] want: &str,
) {
    let want = format!("Some(Variations([({want:?}, String({want:?}))]))");
    assert_eq!(served(defined, entries).await, want);
}
