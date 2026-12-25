//! What `check` asks of a source for a refused flag set file: only what a sound entry of it names.

#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Registry, Status};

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

#[tokio::test]
async fn check_reads_only_what_a_sound_entry_of_a_refused_set_file_names() {
    struct Case {
        name: &'static str,
        set_file: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "a value that does not decode, entries that name nothing",
            set_file: "public: maybe\nflags:\n  - {connection: control}\n  - {}\nsegments:\n  - {}\n",
            want: &["flagsets/b.yaml"],
        },
        Case {
            name: "a broken rule, entries that name nothing or two things",
            set_file: "public: true\nname: Bad\nflags:\n  - {}\n  - {key: a.yaml, prefix: deploy}\n",
            want: &["flagsets/b.yaml"],
        },
        Case {
            name: "one sound entry among them",
            set_file: "public: maybe\nflags:\n  - {}\n  - key: a.yaml\n",
            want: &["a.yaml", "flagsets/b.yaml"],
        },
    ];
    for case in cases {
        let source = Arc::new(Counted {
            files: BTreeMap::from([
                ("flagsets/b.yaml", case.set_file),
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
        let mut loader = Loader::new(cfg, sources, Arc::new(Registry::new()), status);
        assert!(!loader.check().await.is_empty(), "{}", case.name);
        let reads = source
            .reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let reads: Vec<&str> = reads.iter().map(String::as_str).collect();
        assert_eq!(reads, case.want, "{}", case.name);
    }
}

/// What `check` says of a file that a flag set file names, whatever else is wrong with the set file or was told of the
/// named file under another kind.
#[tokio::test]
async fn check_tells_the_faults_of_every_named_file() {
    struct Case {
        name: &'static str,
        files: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str),
    }
    let cases = [
        Case {
            name: "a set file refused for its key settings alone",
            files: &[
                ("flagsets/b.yaml", "flags:\n  - {key: bad.yaml}\n"),
                ("bad.yaml", "f: [\n"),
            ],
            want: ("bad.yaml", "named by flagsets/b.yaml"),
        },
        Case {
            name: "an empty named file",
            files: &[
                (
                    "flagsets/b.yaml",
                    "public: maybe\nflags:\n  - {key: empty.yaml}\n",
                ),
                ("empty.yaml", ""),
            ],
            want: ("empty.yaml", "empty"),
        },
        Case {
            name: "a set file that names itself as segments",
            files: &[(
                "flagsets/b.yaml",
                "colour: x\nflags:\n  - {key: a.yaml}\nsegments:\n  - {key: flagsets/b.yaml}\n",
            )],
            want: ("apiVersion", "named by flagsets/b.yaml"),
        },
        Case {
            name: "a file told as flags and named as segments too",
            files: &[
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
            want: ("apiVersion", "both.yaml"),
        },
    ];
    for case in cases {
        let mut files = BTreeMap::from([("a.yaml", "{}\n")]);
        files.extend(case.files.iter().copied());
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
        let mut loader = Loader::new(cfg, sources, Arc::new(Registry::new()), status);
        let found = loader.check().await;
        assert!(
            found.iter().any(|finding| {
                let line = format!("{finding:?}");
                line.contains(case.want.0) && line.contains(case.want.1)
            }),
            "{}: {found:#?}",
            case.name
        );
    }
}
