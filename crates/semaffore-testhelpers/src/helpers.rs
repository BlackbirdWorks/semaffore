//! Small helpers that the rows of several crates share.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use semaffore_core::{
    Attr, CallBound, ConnStates, MetaRead, Normalize, SdkMeta, SegmentSetup, Segments, Span,
    SpanEnd, Store, Trace, UsageLedger, WriterHints,
};

use crate::{ManualTicker, MemoryStore, segments_document, segments_file};

/// The metadata of a set at `version`, as the SDK announces it: one member, nothing pending.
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

/// The segments of the document `yaml` over `store` as connection `v`, and the ticker they read.
///
/// # Panics
///
/// When `yaml` is not a segments document.
#[must_use]
#[expect(clippy::unwrap_used, reason = "a test with a bad document fails here")]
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
    let doc = segments_document(&segments_file(yaml)).unwrap();
    (setup.build(&doc.segments), clock)
}

/// One answer of one flag, counted as a published flag set counts it.
pub fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

/// A span that records nothing.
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
#[expect(clippy::unwrap_used, reason = "a test without its file fails here")]
pub fn write_file(root: &Path, name: &str, text: &str) {
    let path = root.join(name);
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder).unwrap();
    }
    std::fs::write(path, text).unwrap();
}
