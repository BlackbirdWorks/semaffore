//! One name defined twice in the segments of a flag set: the first definition stands, in the order of the `segments`
//! list and of each document, and the later one is listed as skipped.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_core::segments::{
    CallBound, ConnStates, FileId, Normalize, SegmentConflict, SegmentSetup, Segments, Store,
    SystemTicker,
};
use semaffore_core::trace::Trace;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::MemoryStore;

const ALICE: &str = "segments:\n  - {name: beta, members: [alice]}\n";
const BOB: &str = "segments:\n  - {name: beta, members: [bob]}\n";
const DYNAMIC_BOB: &str = "segments:\n  - {name: beta, connection: v, mode: lookup}\n";
const BOTH: &str =
    "segments:\n  - {name: beta, members: [alice]}\n  - {name: beta, members: [bob]}\n";

fn setup() -> SegmentSetup {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{beta}", &["bob"]);
    let shared: Arc<dyn Store> = store;
    SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    }
}

/// The segments of a flag set that lists `files`, each a key and its text.
fn flag_set(setup: &SegmentSetup, files: &[(&str, &str)]) -> Segments {
    let mut definitions = Vec::new();
    let mut read = Vec::new();
    for (key, yaml) in files {
        let body = semaffore_testhelpers::segments_file(yaml);
        let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        definitions.extend(doc.segments.iter().cloned());
        read.push((FileId::new("files", key, body.as_bytes()), doc));
    }
    setup.build(&definitions).checked_by_object(setup, &read)
}

async fn members(segments: &Segments) -> Vec<&'static str> {
    let mut found = Vec::new();
    for id in ["alice", "bob"] {
        let got = segments
            .prefetch_traced(&[("beta", id)], &Trace::off())
            .await;
        let state = got.state("beta", Some(&serde_json::Value::String(id.to_owned())));
        if state == SegmentState::Member {
            found.push(id);
        }
    }
    found
}

#[tokio::test]
async fn the_first_definition_of_a_name_stands() {
    struct Case {
        name: &'static str,
        files: &'static [(&'static str, &'static str)],
        members: &'static [&'static str],
        conflicts: &'static [(&'static str, &'static str)],
    }
    let cases = [
        Case {
            name: "two files",
            files: &[("z.yaml", ALICE), ("a.yaml", BOB)],
            members: &["alice"],
            conflicts: &[("files/z.yaml", "files/a.yaml")],
        },
        Case {
            name: "two files, the other order",
            files: &[("a.yaml", BOB), ("z.yaml", ALICE)],
            members: &["bob"],
            conflicts: &[("files/a.yaml", "files/z.yaml")],
        },
        Case {
            name: "one file twice",
            files: &[("z.yaml", BOTH)],
            members: &["alice"],
            conflicts: &[("files/z.yaml", "files/z.yaml")],
        },
        Case {
            name: "static before dynamic",
            files: &[("z.yaml", ALICE), ("d.yaml", DYNAMIC_BOB)],
            members: &["alice"],
            conflicts: &[("files/z.yaml", "files/d.yaml")],
        },
        Case {
            name: "dynamic before static",
            files: &[("d.yaml", DYNAMIC_BOB), ("z.yaml", ALICE)],
            members: &["bob"],
            conflicts: &[("files/d.yaml", "files/z.yaml")],
        },
        Case {
            name: "one file listed twice is no conflict",
            files: &[("z.yaml", ALICE), ("z.yaml", ALICE)],
            members: &["alice"],
            conflicts: &[],
        },
    ];
    for case in cases {
        let segments = flag_set(&setup(), case.files);
        let want: Vec<SegmentConflict> = case
            .conflicts
            .iter()
            .map(|(kept, skipped)| SegmentConflict {
                name: "beta".to_owned(),
                kept: (*kept).to_owned(),
                skipped: (*skipped).to_owned(),
            })
            .collect();
        assert_eq!(members(&segments).await, case.members, "{}", case.name);
        assert_eq!(segments.conflicts(), want, "{}", case.name);
    }
}

#[tokio::test]
async fn each_flag_set_has_its_own_names() {
    let setup = setup();
    let first = flag_set(&setup, &[("z.yaml", ALICE)]);
    let second = flag_set(&setup, &[("a.yaml", BOB)]);
    assert_eq!(members(&first).await, ["alice"]);
    assert_eq!(members(&second).await, ["bob"]);
    assert_eq!(first.conflicts(), []);
    assert_eq!(second.conflicts(), []);
}

// a later definition is checked as any other, and a problem names the entry by its position in the file
#[test]
fn a_problem_after_a_repeated_name_names_the_position_in_the_file() {
    for (later, path) in [
        ("{name: beta, members: [b], connection: v}", "segments[1]"),
        (
            "{name: beta, members: [b]}\n  - {name: NO, members: []}",
            "segments[2].name",
        ),
    ] {
        let text = format!("{ALICE}  - {later}\n");
        let body = semaffore_testhelpers::segments_file(&text);
        let refused = semaffore_testhelpers::segments_document(&body).unwrap_err();
        assert!(refused.to_string().contains(path), "{refused}");
    }
}
