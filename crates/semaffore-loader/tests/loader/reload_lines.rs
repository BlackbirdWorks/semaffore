//! The line of an applied change of what is served (semaphore `reloadlog.go`), the ids on the lines of a pass, and the
//! passes of each source.

use rstest::rstest;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use semaffore_config::{ApiKey, Entry};
use semaffore_core::{
    Attr, Component, DefaultSet, InProcess, Registry, ServerStart, SetSource, Source, SourceError,
    Span, SpanEnd, SpanLink, Status, Trace, Tracer,
};
use semaffore_loader::{LaneKey, Loader, LoaderConfig};
use semaffore_testhelpers::{FixedClock, ScriptedSource, Steps, capture_logs};

const FLAG: &str = "on:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const OFF: &str = "off:\n  variations: {a: 2}\n  defaultRule: {variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";

const PASS: ([u8; 16], [u8; 8]) = ([0xab; 16], [0xcd; 8]);

struct Watch;

struct Root;

impl Tracer for Watch {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(Root)
    }

    fn background(&self, _: Component, _: &str) -> Box<dyn Span> {
        Box::new(Root)
    }
}

impl Span for Root {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(Self))
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

impl semaffore_core::Parent for Root {
    fn child(&self, _: &str, _: semaffore_core::SpanKind) -> Box<dyn Span> {
        Box::new(Self)
    }

    fn link(&self) -> Option<SpanLink> {
        SpanLink::new(PASS.0, PASS.1, 1)
    }
}

fn relay(files: &Arc<ScriptedSource>) -> (Steps, Arc<Status>) {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(files);
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::clone(&status),
    )
    .with_clock(Arc::new(FixedClock::epoch()))
    .with_tracer(Arc::new(Watch));
    (Steps::new(loader), status)
}

#[rstest]
#[tokio::test]
async fn an_applied_change_is_told_once_with_its_counts() {
    let written = capture_logs();
    let files = Arc::new(ScriptedSource::default());
    files.put(
        "sets/a.yaml",
        "public: true\nflags:\n  - {key: flags/a.yaml}\n",
    );
    files.put(
        "sets/b.yaml",
        "public: true\nflags:\n  - {key: flags/b.yaml}\n",
    );
    files.put("flags/a.yaml", FLAG);
    files.put("flags/b.yaml", OTHER);
    let (mut relay, _status) = relay(&files);

    relay.pass().await;
    relay.pass().await; // nothing changes: no line
    files.remove("sets/b.yaml");
    files.put("flags/a.yaml", OFF);
    relay.pass().await;

    let text = written.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("runtime reload"))
        .collect();
    let counts = [
        "flagsets.created=2 flagsets.updated=0 flagsets.deleted=0 flags.created=2 flags.updated=0 flags.deleted=0",
        "flagsets.created=0 flagsets.updated=1 flagsets.deleted=1 flags.created=1 flags.updated=0 flags.deleted=2",
    ];
    assert_eq!(lines.len(), 2, "{text}");
    for (line, want) in lines.iter().zip(counts) {
        assert!(line.contains(" INFO "), "{line}");
        assert!(line.contains(want), "{line}");
        assert!(
            line.contains("outcome=\"applied\" code=\"applied\""),
            "{line}"
        );
        assert!(
            line.contains("objects.invalid=0 rejected=0 duration=0ns"),
            "{line}"
        );
    }
}

#[rstest]
#[tokio::test]
async fn the_lines_of_a_pass_carry_its_ids_and_its_source_counts_it() {
    let written = capture_logs();
    let files = Arc::new(ScriptedSource::default());
    files.fail_lists(SourceError::failed("unreachable"));
    let (mut relay, status) = relay(&files);

    relay.pass().await;

    let text = written.text();
    let line = text
        .lines()
        .find(|line| line.contains("has never been read"))
        .unwrap();
    let ids = format!("trace_id={} span_id={}", "ab".repeat(16), "cd".repeat(8));
    assert!(line.contains(&ids), "{line}");

    let source = status.report().sources.first().cloned().unwrap();
    assert_eq!(source.source, "c/sets/");
    assert_eq!((source.passes, source.failures), (0, 1));
    assert_eq!(source.last_pass, None);
    let error = source.last_error.unwrap();
    assert!(error.starts_with("cannot list c: "), "{error}");

    files.recover();
    files.put(
        "sets/a.yaml",
        "public: true\nflags:\n  - {key: flags/a.yaml}\n",
    );
    files.put("flags/a.yaml", FLAG);
    relay.pass().await;
    let report = status.report();
    let source = report.sources.first().unwrap();
    assert_eq!((source.passes, source.failures), (1, 1));
    assert!(source.last_pass.is_some() && source.last_error.is_some());
    assert_eq!(
        report.set_files.get("a").map(String::as_str),
        Some("c/sets/a.yaml")
    );
}

/// The counts of one line, from `objects.ok` to `objects.invalid`.
fn objects(line: &str) -> &str {
    let (counts, _) = line.split_once(" rejected=").unwrap();
    counts.get(counts.find("objects.ok=").unwrap()..).unwrap()
}

fn reloads(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| line.contains("runtime reload"))
        .collect()
}

fn set_of(files: &ScriptedSource, set: &str, flag_keys: &[String]) {
    let entries: Vec<String> = flag_keys
        .iter()
        .map(|key| format!("  - {{key: {key}}}\n"))
        .collect();
    files.put(
        &format!("sets/{set}.yaml"),
        &format!("public: true\nflags:\n{}", entries.concat()),
    );
}

struct AKeptFileCountsOnceByCase {
    /// The files that are broken after the first pass, out of `files`.
    files: usize,
    unreadable: bool,
    want: &'static str,
}

#[rstest]
#[case::one_file_that_no_longer_decodes(AKeptFileCountsOnceByCase {
            files: 1,
            unreadable: false,
            want: "objects.ok=3 objects.stale=0 objects.missing=0 objects.pending=0 objects.invalid=1",
        })]
#[case::one_file_that_cannot_be_read_again(AKeptFileCountsOnceByCase {
            files: 1,
            unreadable: true,
            want: "objects.ok=3 objects.stale=1 objects.missing=0 objects.pending=0 objects.invalid=0",
        })]
#[case::more_kept_files_than_the_list_names(AKeptFileCountsOnceByCase {
            files: 25,
            unreadable: true,
            want: "objects.ok=27 objects.stale=25 objects.missing=0 objects.pending=0 objects.invalid=0",
        })]
#[tokio::test]
async fn a_kept_file_counts_once_by_its_state_and_a_changed_flag_is_an_update(
    #[case] case: AKeptFileCountsOnceByCase,
) {
    let written = capture_logs();
    let files = Arc::new(ScriptedSource::default());
    let broken: Vec<String> = (0..case.files)
        .map(|at| format!("flags/b{at:02}.yaml"))
        .collect();
    for (at, key) in broken.iter().enumerate() {
        files.put(
            key,
            &format!("f{at}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
        );
        set_of(&files, &format!("s{at:02}"), std::slice::from_ref(key));
    }
    files.put("flags/a.yaml", FLAG);
    set_of(&files, "a", &["flags/a.yaml".to_owned()]);
    let (mut relay, _status) = relay(&files);
    relay.pass().await;
    for key in &broken {
        files.put(key, "f: [");
        if case.unreadable {
            files.fail_read(key, SourceError::failed("unreachable"));
        }
    }
    // the same key with other content: an update, so that the change is served and told
    files.put(
        "flags/a.yaml",
        "on:\n  variations: {a: 3}\n  defaultRule: {variation: a}\n",
    );
    relay.pass().await;

    let text = written.text();
    let lines = reloads(&text);
    let line = lines.last().unwrap();
    assert!(
        line.contains("flags.created=0 flags.updated=1 flags.deleted=0"),
        "{line}"
    );
    assert_eq!(objects(line), case.want, "{line}");
}

/// A clock that the test moves.
#[derive(Default)]
struct Moved(AtomicI64);

impl semaffore_eval::Clock for Moved {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap()
    }
}

#[rstest]
#[tokio::test]
async fn a_publication_without_a_pass_is_not_timed_from_an_older_one() {
    let written = capture_logs();
    let files = Arc::new(ScriptedSource::default());
    files.put("flags/a.yaml", FLAG);
    files.put("flags/b.yaml", OTHER);
    set_of(&files, "a", &["flags/a.yaml".to_owned()]);
    files.put(
        "more/b.yaml",
        "public: true\nflags:\n  - {key: flags/b.yaml}\n",
    );
    let clock = Arc::new(Moved::default());
    let places = ["sets/", "more/"].map(|prefix| SetSource {
        connection: "c".to_owned(),
        prefix: prefix.to_owned(),
    });
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(&files);
    let loader = Loader::new(
        LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources: places.to_vec(),
            default_set: None,
        },
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::new(Status::new()),
    )
    .with_clock(Arc::<Moved>::clone(&clock));
    let mut relay = Steps::new(loader);
    relay.pass().await;
    clock.0.store(100, Ordering::SeqCst);

    let [first, _] = places;
    relay.gather().reshape(vec![(LaneKey::Source(first), 0)]);

    let text = written.text();
    let line = *reloads(&text).last().unwrap();
    assert!(line.contains("flagsets.deleted=1"), "{line}");
    assert!(line.contains("duration=0ns"), "{line}");
}

#[rstest]
#[case::on(Some(InProcess::default()), 1)]
#[case::off(None, 0)]
#[tokio::test]
async fn an_applied_change_counts_the_flags_refused_to_in_process_providers(
    #[case] in_process: Option<InProcess>,
    #[case] told: usize,
) {
    let wide = "wide:\n  variations: {a: 4294967296}\n  defaultRule: {variation: a}\n";
    let written = capture_logs();
    let files = Arc::new(ScriptedSource::default());
    files.put("flags/a.yaml", &format!("{FLAG}{wide}"));
    set_of(&files, "a", &["flags/a.yaml".to_owned()]);
    let (relay, _status) = relay(&files);
    let mut relay = relay.with(|loader| loader.with_in_process(in_process.map(Arc::new)));
    relay.pass().await;

    let text = written.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("served disabled to in-process providers"))
        .collect();
    assert_eq!(lines.len(), told, "{text}");
    for line in lines {
        assert!(line.contains(" WARN "), "{line}");
        assert!(
            line.contains(
                "flags_in_reloaded_flag_sets=1 metadata=\"semaphore_in_process_refused\""
            ),
            "{line}"
        );
    }
}

/// semaphore `claims.go`: a flag set file that fails as a whole says `keptPrevious` by what the flag set serves, not by
/// its first broken file.
#[rstest]
#[case::a_new_broken_file_beside_a_served_version(true)]
#[case::a_flag_set_that_was_never_served(false)]
#[tokio::test]
async fn a_set_listed_whole_keeps_its_previous_version_while_it_is_served(#[case] served: bool) {
    let files = Arc::new(ScriptedSource::default());
    files.put("flags/a.yaml", FLAG);
    if served {
        set_of(&files, "a", &["flags/a.yaml".to_owned()]);
    }
    let (mut relay, status) = relay(&files);
    relay.pass().await;
    files.put("flags/new.yaml", "f: [");
    set_of(&files, "a", &["flags/new.yaml".to_owned()]);
    relay.pass().await;
    relay.pass().await;

    let report = status.report();
    let listed: Vec<(&str, bool)> = report
        .place
        .invalid
        .iter()
        .map(|file| (file.file.as_str(), file.kept_previous))
        .collect();
    assert_eq!(listed, [("c/sets/a.yaml", served)]);
}

/// The same of the flag set `default`, whose flag set file is the `flags` block of the bootstrap file.
#[rstest]
#[case::its_only_file_broken_after_it_was_served(true)]
#[case::never_served(false)]
#[tokio::test]
async fn the_set_of_the_flags_block_keeps_its_previous_version_while_it_is_served(
    #[case] served: bool,
) {
    let files = Arc::new(ScriptedSource::default());
    files.put("flags/a.yaml", if served { FLAG } else { "f: [" });
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: Vec::new(),
        default_set: Some(DefaultSet {
            sources: vec![Entry {
                connection: Some("c".to_owned()),
                key: Some("flags/a.yaml".to_owned()),
                prefix: None,
            }],
            segments: Vec::new(),
            api_keys: vec![ApiKey::from(semaffore_testhelpers::word_of("the block"))],
            connection: "c".to_owned(),
        }),
    };
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(&files);
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::clone(&status),
    );
    let mut relay = Steps::new(loader);
    relay.pass().await;
    files.put("flags/a.yaml", "g: [");
    relay.pass().await;
    relay.pass().await;

    let report = status.report();
    let listed: Vec<bool> = report
        .place
        .invalid
        .iter()
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(listed, [served]);
}
