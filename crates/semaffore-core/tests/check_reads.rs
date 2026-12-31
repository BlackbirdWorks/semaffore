//! What `check` asks of a source for a refused flag set file: only what a sound entry of it names.

#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Loader, LoaderConfig, Object, ObjectInfo, Registry, SetSource, Source, SourceError,
    Status, Version,
};

struct Counted {
    files: BTreeMap<&'static str, &'static str>,
    reads: Mutex<BTreeSet<String>>,
}

impl Source for Counted {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let files = self.files.iter().filter(|(key, _)| key.starts_with(prefix));
            Ok(files
                .map(|(key, body)| ObjectInfo {
                    key: (*key).to_owned(),
                    version: Version::new(*body),
                    size: None,
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.reads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key.to_owned());
            let body = self.files.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(*body),
                body: body.as_bytes().to_vec(),
                modified: None,
            })
        })
    }
}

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
    "public: maybe\nflags:\n  - {}\n  - key: a.yaml\n",
    &["a.yaml", "flagsets/b.yaml"]
)]
#[tokio::test]
async fn check_reads_only_what_a_sound_entry_of_a_refused_set_file_names(
    #[case] set_file: &'static str,
    #[case] want: &[&str],
) {
    let source = Arc::new(Counted {
        files: BTreeMap::from([
            ("flagsets/b.yaml", set_file),
            ("a.yaml", "{}\n"),
            ("deploy/values.yaml", "image: x\n"),
            ("unrelated.yaml", "image: x\n"),
        ]),
        reads: Mutex::default(),
    });
    let held: Arc<dyn Source> = Arc::<Counted>::clone(&source);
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
    let reads = source
        .reads
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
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
                    "public: maybe\nflags:\n  - {key: empty.yaml}\n",
                ),
                ("empty.yaml", ""),
            ],
    ("empty.yaml", "empty")
)]
#[case::a_set_file_that_names_itself_as_segments(
    &[(
                "flagsets/b.yaml",
                "colour: x\nflags:\n  - {key: a.yaml}\nsegments:\n  - {key: flagsets/b.yaml}\n",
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
                    "colour: x\nflags:\n  - {key: a.yaml}\nsegments:\n  - {key: both.yaml}\n",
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
    let source: Arc<dyn Source> = Arc::new(Counted {
        files,
        reads: Mutex::default(),
    });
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
