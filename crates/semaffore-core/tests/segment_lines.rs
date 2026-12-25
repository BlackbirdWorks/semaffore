//! The warnings of the segments (semaphore `resolver/oversize.go`): an id over the limit, and a segment that is missing
//! in the store and comes back. One state for each segment, however many flag sets hold it; no id in any line.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use semaffore_core::segments::{
    CallBound, ConnStates, FileId, Normalize, SegmentSetup, Segments, Store,
};
use semaffore_core::trace::Trace;
use semaffore_testhelpers::{ManualTicker, MemoryStore};

#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Written {
    /// The lines since the last call.
    fn take(&self) -> Vec<String> {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| line.trim().to_owned())
            // the lines about a connection are not of these rows
            .filter(|line| line.contains(" segment="))
            .collect()
    }
}

const FILE: &str = "segments:\n  - {name: look, connection: v, mode: lookup, missingKey: unknown}\n  - {name: snap, connection: v, mode: snapshot}\n";
const OVERSIZE: &str = "a segment lookup id is longer than segments.resolver.maxIdBytes: it is not a member of any \
    segment (a longer id can never be stored); this line is written at most once a minute for each segment";
const MISSING: &str = "a segment does not exist in the store and says missingKey unknown: its lookups stay unknown and \
    the failure policy (onError) of the segment applies";
const BACK: &str = "a segment that was missing exists in the store again";

async fn flag_set(setup: &SegmentSetup) -> Arc<Segments> {
    let body = semaffore_testhelpers::segments_file(FILE);
    let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let file = FileId::new("files", "beta.yaml", body.as_bytes());
    let built = setup
        .build(&doc.segments)
        .checked_by_object(setup, &[(file, doc)]);
    built.refresh().await;
    Arc::new(built)
}

async fn ask(segments: &Segments, name: &str, id: &str) {
    segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
}

#[tokio::test]
async fn a_segment_tells_of_a_long_id_and_of_its_absence_once_for_all_flag_sets() {
    let written = Written::default();
    let writer = written.clone();
    let _default = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 8,
        normalize: Normalize::None,
    };
    let sets = [flag_set(&setup).await, flag_set(&setup).await];
    written.take();
    let long = "a-long-id-1";
    let oversize = |name: &str| format!("WARN {OVERSIZE} segment=\"{name}\" length=11 limit=8");

    for (step, advance, segment, want) in [
        ("first long id", 0, "look", vec![oversize("look")]),
        ("within the minute", 59, "look", vec![]),
        ("another segment", 0, "snap", vec![oversize("snap")]),
        ("after the minute", 1, "look", vec![oversize("look")]),
    ] {
        clock.advance(Duration::from_secs(advance));
        for set in &sets {
            ask(set, segment, long).await;
        }
        assert_eq!(written.take(), want, "{step}");
    }

    let missing = vec![format!("WARN {MISSING} segment=\"look\"")];
    for (step, put, want) in [
        ("missing", false, missing),
        ("still missing", false, vec![]),
        ("found", true, vec![format!("INFO {BACK} segment=\"look\"")]),
        ("still found", true, vec![]),
    ] {
        if put {
            store.put_set("semaphore:segment:{look}", &["bob"]);
        }
        // past every ttl of the caches
        clock.advance(Duration::from_secs(60));
        for set in &sets {
            ask(set, "look", "alice").await;
        }
        assert_eq!(written.take(), want, "{step}");
    }

    // the holder finds a returned set before any lookup does, and lookups are then answered from what it holds
    let missing = vec![format!("WARN {MISSING} segment=\"look\"")];
    let store = Arc::new(MemoryStore::new());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        ..setup
    };
    let held = flag_set(&setup).await;
    written.take();
    ask(&held, "look", "alice").await;
    assert_eq!(written.take(), missing, "missing before the holder");
    store.put_set("semaphore:segment:{look}", &["bob"]);
    clock.advance(Duration::from_secs(60));
    held.refresh_held_by_connection(None).await;
    ask(&held, "look", "alice").await;
    assert_eq!(
        written.take(),
        [format!("INFO {BACK} segment=\"look\"")],
        "found by the holder"
    );
}
