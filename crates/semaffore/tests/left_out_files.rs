//! Only YAML is read, and the log says so for a JSON or TOML file that is named or that a folder holds.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Loader, Registry, Status};
use semaffore_testhelpers::{Steps, capture_logs, write_file};

const LEFT_OUT: &str =
    "flag data: JSON and TOML files are not read (only YAML is read): rewrite them as YAML";
const FLAG: &str = semaffore_testhelpers::fixtures::SINGLE_FLAG;
const PUBLIC: &str = "name: shop\npublic: true\n";

/// A loader of the flag set files under `sets/` of `dir`, with `block` added to the bootstrap.
async fn steps(dir: &std::path::Path, block: &str) -> Steps {
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: {}}}\nflagSets:\n  sources: [{{connection: c, prefix: sets/}}]\n{block}server:\n  listeners: [{{name: api, address: \"127.0.0.1:{port}\"}}]\n",
        dir.display()
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None).await.unwrap();
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    );
    Steps::new(loader.with_segments(parts.segment_setup))
}

/// The lines that tell of files left out, without their time.
fn told(log: &str) -> Vec<&str> {
    log.lines()
        .filter(|line| line.contains(LEFT_OUT) && line.contains("WARN"))
        .filter_map(|line| line.split_once(LEFT_OUT).map(|(_, fields)| fields.trim()))
        .collect()
}

#[rstest]
#[case::a_flag_set_file_in_json(
    "",
    &[("sets/s.json", "{}")],
    &[r#"connection=c prefix=sets/ count=1 files="sets/s.json""#]
)]
#[case::a_toml_file_beside_the_yaml_one_of_a_folder(
    "",
    &[("sets/s.yaml", "flags: [{prefix: f/}]\n"), ("f/f.TOML", ""), ("f/g.yaml", FLAG)],
    &[r#"connection=c prefix=f/ count=1 files="f/f.TOML""#]
)]
#[case::two_files_are_one_line(
    "",
    &[("sets/s.yaml", "flags: [{prefix: f/}]\n"), ("f/a.json", "{}"), ("f/b.json", "{}"), ("f/g.yaml", FLAG)],
    &[r#"connection=c prefix=f/ count=2 files="f/a.json", "f/b.json""#]
)]
#[case::a_folder_that_two_lanes_read_is_one_line(
    "flags: {sources: [{connection: c, prefix: f/}]}\n",
    &[("sets/s.yaml", "flags: [{prefix: f/}]\n"), ("f/a.json", "{}"), ("f/g.yaml", FLAG)],
    &[r#"connection=c prefix=f/ count=1 files="f/a.json""#]
)]
#[case::other_names_stay_quiet(
    "",
    &[("sets/s.yaml", "flags: [{prefix: f/}]\n"), ("f/README.md", ""), ("f/.f.json", "{}"), ("f/g.yaml", FLAG)],
    &[]
)]
#[tokio::test]
async fn a_folder_says_once_what_it_leaves_out(
    #[case] block: &str,
    #[case] files: &[(&str, &str)],
    #[case] want: &[&str],
) {
    let dir = tempfile::tempdir().unwrap();
    for (name, body) in files {
        let text = if name.ends_with("s.yaml") {
            format!("{PUBLIC}{body}")
        } else {
            (*body).to_owned()
        };
        write_file(dir.path(), name, &text);
    }
    let logs = capture_logs();
    let mut relay = steps(dir.path(), block).await;
    for _ in 0..3 {
        relay.pass().await;
    }
    assert_eq!(told(&logs.text()), want);
}

#[rstest]
#[tokio::test]
async fn the_line_is_written_again_when_the_files_change() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "sets/a.json", "{}");
    let logs = capture_logs();
    let mut relay = steps(dir.path(), "").await;
    relay.pass().await;
    write_file(dir.path(), "sets/b.json", "{}");
    relay.pass().await;
    relay.pass().await;
    assert_eq!(
        told(&logs.text()),
        &[
            "connection=c prefix=sets/ count=1 files=\"sets/a.json\"",
            "connection=c prefix=sets/ count=2 files=\"sets/a.json\", \"sets/b.json\"",
        ]
    );
}

#[rstest]
#[tokio::test]
async fn the_line_is_written_again_when_the_files_come_back() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "sets/a.json", "{}");
    let logs = capture_logs();
    let mut relay = steps(
        dir.path(),
        "flags: {sources: [{connection: c, prefix: sets/}]}\n",
    )
    .await;
    relay.pass().await;
    std::fs::remove_file(dir.path().join("sets/a.json")).unwrap();
    relay.pass().await;
    write_file(dir.path(), "sets/a.json", "{}");
    relay.pass().await;
    assert_eq!(
        told(&logs.text()),
        &[
            "connection=c prefix=sets/ count=1 files=\"sets/a.json\"",
            "connection=c prefix=sets/ count=1 files=\"sets/a.json\"",
        ]
    );
}

/// The reason that the relay gives for a flag set that names `entries`.
#[rstest]
#[case::a_named_json_flag_file(
    "flags: [{key: f/f.json}]\n",
    "f/f.json",
    "the object is not valid: only YAML is read"
)]
#[case::a_named_toml_segments_file(
    "flags: [{key: g.yaml}]\nsegments: [{key: f/s.toml}]\n",
    "f/s.toml",
    "the object is not valid: only YAML is read"
)]
#[case::a_folder_that_holds_only_json(
    "flags: [{prefix: f/}]\n",
    "f/f.json",
    "no YAML flag file: only YAML is read, and the folder holds JSON or TOML files"
)]
#[tokio::test]
async fn a_flag_set_says_that_only_yaml_is_read(
    #[case] entries: &str,
    #[case] file: &str,
    #[case] reason: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "sets/s.yaml", &format!("{PUBLIC}{entries}"));
    write_file(dir.path(), "g.yaml", FLAG);
    write_file(dir.path(), file, "{}");
    let logs = capture_logs();
    let mut relay = steps(dir.path(), "").await;
    for _ in 0..3 {
        relay.pass().await;
    }
    let text = logs.text();
    assert_eq!(
        (
            logs.lines_with(reason) > 0,
            logs.lines_with("needs at least one source")
        ),
        (true, 0),
        "{text}"
    );
}
