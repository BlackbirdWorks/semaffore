//! The line of an applied change of what is served (semaphore `reloadlog.go`), the ids on the lines of a pass, and the
//! passes of each source.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Registry, Status};
use semaffore_core::trace::{Attr, Component, ServerStart, Span, SpanEnd, SpanLink, Trace, Tracer};
use semaffore_testhelpers::{FixedClock, Steps, capture_logs};

const FLAG: &str = "on:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const OFF: &str = "off:\n  variations: {a: 2}\n  defaultRule: {variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";

/// Files by key; a `down` store answers nothing.
#[derive(Default)]
struct Files {
    held: Mutex<BTreeMap<String, String>>,
    down: AtomicBool,
}

impl Files {
    fn put(&self, key: &str, body: &str) {
        self.held
            .lock()
            .unwrap()
            .insert(key.to_owned(), body.to_owned());
    }
}

struct Shared(Arc<Files>);

impl Source for Shared {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let down = self.0.down.load(std::sync::atomic::Ordering::SeqCst);
        let found: Vec<ObjectInfo> = self
            .0
            .held
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key: key.clone(),
                version: Version::new(body.clone()),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async move {
            if down {
                Err(SourceError::failed("unreachable"))
            } else {
                Ok(found)
            }
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        let found = self.0.held.lock().unwrap().get(key).map(|body| Object {
            key: key.to_owned(),
            version: Version::new(body.clone()),
            body: body.clone().into_bytes(),
            modified: None,
        });
        Box::pin(async move { found.ok_or(SourceError::NotFound) })
    }
}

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

impl semaffore_core::trace::Parent for Root {
    fn child(&self, _: &str, _: semaffore_core::trace::SpanKind) -> Box<dyn Span> {
        Box::new(Self)
    }

    fn link(&self) -> Option<SpanLink> {
        SpanLink::new(PASS.0, PASS.1, 1)
    }
}

fn relay(files: &Arc<Files>) -> (Steps, Arc<Status>) {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Shared(Arc::clone(files)));
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::new()),
        Arc::clone(&status),
    )
    .with_clock(Arc::new(FixedClock::epoch()))
    .with_tracer(Arc::new(Watch));
    (Steps::new(loader), status)
}

#[tokio::test]
async fn an_applied_change_is_told_once_with_its_counts() {
    let written = capture_logs();
    let files = Arc::new(Files::default());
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
    files.held.lock().unwrap().remove("sets/b.yaml");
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

#[tokio::test]
async fn the_lines_of_a_pass_carry_its_ids_and_its_source_counts_it() {
    let written = capture_logs();
    let files = Arc::new(Files::default());
    files.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let (mut relay, status) = relay(&files);

    relay.pass().await;

    let text = written.text();
    let line = text
        .lines()
        .find(|line| line.contains("could not be listed"))
        .unwrap();
    let ids = format!("trace_id={} span_id={}", "ab".repeat(16), "cd".repeat(8));
    assert!(line.contains(&ids), "{line}");

    let source = status.report().sources.first().cloned().unwrap();
    assert_eq!(source.source, "c/sets/");
    assert_eq!((source.passes, source.failures), (0, 1));
    assert_eq!(source.last_pass, None);
    let error = source.last_error.unwrap();
    assert!(error.starts_with("cannot list c: "), "{error}");

    files.down.store(false, std::sync::atomic::Ordering::SeqCst);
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
