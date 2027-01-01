//! Small helpers that the rows of several crates share.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use semaffore_config::{Layout, MissingKey, SegmentOnError};

use semaffore_core::{
    Attr, CallBound, Command, ConnStates, DEFAULT_VERSION_INTERVAL, LookupSpec, MetaRead,
    Normalize, SdkMeta, SegmentSetup, Segments, Span, SpanEnd, Store, Trace, WriterHints,
};
use semaffore_usage::UsageLedger;

use crate::{ManualTicker, MemoryStore, segments_document, segments_file};

/// The metadata of a set at `version`, as the SDK announces it: one member, nothing pending.
///
/// ```
/// use semaffore_core::MetaRead;
///
/// let read = semaffore_testhelpers::announced(3);
/// assert!(matches!(read, MetaRead::Found(meta) if meta.version == Some(3)));
/// ```
#[must_use]
pub fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: WriterHints::default(),
    })
}

/// A panic payload that panics as it is dropped, for a row about code that drops what it caught.
///
/// ```
/// let dropped = std::panic::catch_unwind(|| drop(semaffore_testhelpers::Bomb));
/// assert!(dropped.is_err());
/// ```
pub struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new("the payload fails as it is dropped"));
    }
}

/// The lookup of `alice` in the set at `key`.
///
/// ```
/// use semaffore_core::Command;
///
/// let command = semaffore_testhelpers::alice_in("k");
/// assert!(matches!(command, Command::Members { key, ids } if key == "k" && ids == ["alice"]));
/// ```
#[must_use]
pub fn alice_in(key: &str) -> Command {
    Command::Members {
        key: key.to_owned(),
        ids: vec!["alice".to_owned()],
    }
}

/// The segments of the document `yaml` over `store` as connection `v`, and the ticker they read.
///
/// # Panics
///
/// When `yaml` is not a segments document.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_testhelpers::{MemoryStore, segments_on};
///
/// let yaml = "segments:\n  - {name: s, connection: v, mode: snapshot}\n";
/// let (_segments, ticker) = segments_on(yaml, &Arc::new(MemoryStore::new()));
/// ticker.advance(std::time::Duration::from_secs(1));
/// ```
#[must_use]
pub fn segments_on(yaml: &str, store: &Arc<MemoryStore>) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let document = segments_document(&segments_file(yaml));
    assert!(document.is_ok(), "{:?}", document.as_ref().err());
    let definitions = document.map_or_default(|read| read.segments);
    (setup.build(&definitions), clock)
}

/// One answer of one flag, counted as a published flag set counts it.
///
/// ```
/// use semaffore_usage::UsageLedger;
///
/// let ledger = UsageLedger::new();
/// semaffore_testhelpers::count(&ledger, "default", "a", 1_700_000_000);
/// assert_eq!(ledger.drain_at(i64::MAX).len(), 1);
/// ```
pub fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

/// A span that records nothing.
///
/// ```
/// use semaffore_core::{Span, SpanEnd};
/// use semaffore_testhelpers::NoSpan;
///
/// NoSpan.finish(SpanEnd::default());
/// ```
pub struct NoSpan;

impl Span for NoSpan {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

/// Write `text` to the file `name` under `root`, making its folders.
///
/// # Panics
///
/// When the folder or the file cannot be written.
///
/// ```
/// let root = std::env::temp_dir().join(format!("semaffore-write-{}", std::process::id()));
/// semaffore_testhelpers::write_file(&root, "a/b.txt", "text");
/// assert_eq!(std::fs::read_to_string(root.join("a/b.txt")).unwrap(), "text");
/// std::fs::remove_dir_all(root).unwrap();
/// ```
pub fn write_file(root: &Path, name: &str, text: &str) {
    let path = root.join(name);
    let written = path
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&path, text));
    assert!(written.is_ok(), "{}: {written:?}", path.display());
}

/// A [`SegmentSetup`] with no store: the rows name their stores and whatever else differs.
///
/// ```
/// assert!(semaffore_testhelpers::segment_setup().stores.is_empty());
/// ```
#[must_use]
pub fn segment_setup() -> SegmentSetup {
    SegmentSetup {
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
        states: ConnStates::default(),
        call: CallBound::default(),
    }
}

/// A set-layout lookup of `key` on the connection `v`: not a member when missing or failed, one cache shard, not held.
///
/// ```
/// assert_eq!(semaffore_testhelpers::lookup_spec("k".to_owned()).connection, "v");
/// ```
#[must_use]
pub fn lookup_spec(key: String) -> LookupSpec {
    LookupSpec {
        connection: "v".to_owned(),
        layout: Layout::Set,
        key,
        missing: MissingKey::NotMember,
        on_error: SegmentOnError::NotMember,
        normalize: Normalize::None,
        ttl: Duration::from_secs(30),
        negative_ttl: Duration::from_secs(5),
        max_entries: 10,
        hold: false,
        meta_key: None,
        version_key: None,
        interval: DEFAULT_VERSION_INTERVAL,
    }
}

/// Yields to the other tasks until `done` holds; false when the test guard is over first. It runs no timer between two
/// looks, so it also serves a test under a paused clock.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// assert!(semaffore_testhelpers::yield_until("at once", || true).await);
/// # });
/// ```
#[must_use]
pub async fn yield_until(what: &str, mut done: impl FnMut() -> bool) -> bool {
    crate::within_test_timeout(what, async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok()
}

/// Makes a fifo at `path`; whether one was made. No `mkfifo` command: a child of the test process holds a copy of every
/// open lock until its exec, and rows that run at once open and drop such locks.
///
/// ```
/// assert!(!semaffore_testhelpers::make_fifo(std::path::Path::new("/nowhere/at/all")));
/// ```
#[must_use]
pub fn make_fifo(path: &Path) -> bool {
    #[cfg(not(target_vendor = "apple"))]
    {
        use rustix::fs::{CWD, FileType, Mode, mknodat};
        mknodat(CWD, path, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0).is_ok()
    }
    #[cfg(target_vendor = "apple")]
    {
        std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .is_ok_and(|status| status.success())
    }
}

/// Makes a unix socket file at `path`; whether one was made.
///
/// ```
/// assert!(!semaffore_testhelpers::make_socket(std::path::Path::new("/nowhere/at/all")));
/// ```
#[must_use]
pub fn make_socket(path: &Path) -> bool {
    std::os::unix::net::UnixListener::bind(path).is_ok()
}
