//! What `check` asks of a source for a refused flag set file: only what a sound entry of it names.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{Registry, SetSource, Source, Status};
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::ScriptedSource;

#[rstest]
#[case::a_value_that_does_not_decode_entries_that_name_nothing(
    "public: maybe\nflags:\n  - {connection: control}\n  - {}\nsegments:\n  - {}\n",
    &["flagsets/b.yaml"]
)]
#[case::a_broken_rule_entries_that_name_nothing_or_two_things(
    "public: true\nname: Bad\nflags:\n  - {}\n  - {key: a.yaml, prefix: deploy}\n",
    &["flagsets/b.yaml"]
)]
#[case::one_sound_entry_among_them(
    "public: true\nflags:\n  - {}\n  - key: a.yaml\n",
    &["a.yaml", "flagsets/b.yaml"]
)]
#[tokio::test]
async fn check_reads_only_what_a_sound_entry_of_a_refused_set_file_names(
    #[case] set_file: &'static str,
    #[case] want: &[&str],
) {
    let source = Arc::new(ScriptedSource::new([
        ("flagsets/b.yaml", set_file),
        ("a.yaml", "{}\n"),
        ("deploy/values.yaml", "image: x\n"),
        ("unrelated.yaml", "image: x\n"),
    ]));
    let held: Arc<dyn Source> = Arc::<ScriptedSource>::clone(&source);
    let cfg = LoaderConfig {
        set_sources: vec![SetSource {
            connection: "control".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        ..LoaderConfig::default()
    };
    let sources = BTreeMap::from([("control".to_owned(), held)]);
    let status = Arc::new(Status::new());
    let mut loader = Loader::new(cfg, sources, Arc::new(Registry::default()), status);
    assert!(!loader.check().await.is_empty(), "the set file is refused");
    let reads = source.read_keys();
    let reads: Vec<&str> = reads.iter().map(String::as_str).collect();
    assert_eq!(reads, want);
}

/// What `check` says of a file that a flag set file names, whatever else is wrong with the set file or was told of the
/// named file under another kind.
#[rstest]
#[case::a_set_file_refused_for_its_key_settings_alone(
    &[
                ("flagsets/b.yaml", "flags:\n  - {key: bad.yaml}\n"),
                ("bad.yaml", "f: [\n"),
            ],
    ("bad.yaml", "named by flagsets/b.yaml")
)]
#[case::an_empty_named_file(
    &[
                (
                    "flagsets/b.yaml",
                    "public: true\nflags:\n  - {key: empty.yaml}\n",
                ),
                ("empty.yaml", ""),
            ],
    ("empty.yaml", "empty")
)]
#[case::a_set_file_that_names_itself_as_segments(
    &[(
                "flagsets/b.yaml",
                "public: true\nflags:\n  - {key: a.yaml}\nsegments:\n  - {key: flagsets/b.yaml}\n",
            )],
    ("apiVersion", "named by flagsets/b.yaml")
)]
#[case::a_file_told_as_flags_and_named_as_segments_too(
    &[
                (
                    "flagsets/a.yaml",
                    "name: a\napiKeys: [k]\nflags:\n  - {key: both.yaml}\n",
                ),
                (
                    "flagsets/b.yaml",
                    "public: true\nflags:\n  - {key: a.yaml}\nsegments:\n  - {key: both.yaml}\n",
                ),
                ("both.yaml", "f:\n  variations: {a: 1}\n"),
            ],
    ("apiVersion", "both.yaml")
)]
#[tokio::test]
async fn check_tells_the_faults_of_every_named_file(
    #[case] named: &[(&'static str, &'static str)],
    #[case] want: (&str, &str),
) {
    let mut files = BTreeMap::from([("a.yaml", "{}\n")]);
    files.extend(named.iter().copied());
    let source: Arc<dyn Source> = Arc::new(ScriptedSource::new(files));
    let cfg = LoaderConfig {
        set_sources: vec![SetSource {
            connection: "control".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        ..LoaderConfig::default()
    };
    let sources = BTreeMap::from([("control".to_owned(), source)]);
    let status = Arc::new(Status::new());
    let mut loader = Loader::new(cfg, sources, Arc::new(Registry::default()), status);
    let found = loader.check().await;
    assert!(
        found.iter().any(|finding| {
            let line = format!("{finding:?}");
            line.contains(want.0) && line.contains(want.1)
        }),
        "{found:#?}"
    );
}
