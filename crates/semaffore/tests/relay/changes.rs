//! What the change feed tells when files change, against the rows that the Go relay gives for the same files
//! (`tools/golden/change_feed`).

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{
    CallBound, Change, ChangeFeed, ChangeLane, ConnStates, Normalize, SegmentSetup, Transport,
};
use semaffore_testhelpers::{ManualTicker, word_of};
use serde::Deserialize;

use crate::{Prepared, Rig};

const KEY_WORDS: &str = "tenant key";
const OTHER_KEY_WORDS: &str = "other";
const FLAG: &str = "  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n";

#[derive(Deserialize)]
struct Step {
    name: String,
    files: Files,
}

#[derive(Deserialize)]
struct Files {
    flags: String,
    segments: String,
    one: String,
    two: String,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Told {
    flag_set: String,
    tag: String,
    added: Vec<String>,
    deleted: Vec<String>,
    updated: Vec<String>,
}

#[derive(Deserialize)]
struct Row {
    name: String,
    tag: String,
    public: String,
    changes: Vec<Told>,
}

fn told(change: &Change) -> Told {
    let difference = &change.difference;
    Told {
        flag_set: change.flag_set.clone(),
        tag: change.identity.tag.to_string(),
        added: difference.added.keys().cloned().collect(),
        deleted: difference.deleted.keys().cloned().collect(),
        updated: difference.updated.keys().cloned().collect(),
    }
}

/// The names `kind:flag` of a change.
fn names(change: &Change) -> Vec<String> {
    let Told {
        added,
        deleted,
        updated,
        ..
    } = told(change);
    [("added", added), ("deleted", deleted), ("updated", updated)]
        .into_iter()
        .flat_map(|(kind, keys)| keys.into_iter().map(move |key| format!("{kind}:{key}")))
        .collect()
}

impl Files {
    fn write(&self, rig: &Prepared) {
        for (name, text) in [
            ("flags.yaml", &self.flags),
            ("segs.yaml", &self.segments),
            ("one.yaml", &self.one),
            ("two.yaml", &self.two),
        ] {
            std::fs::write(rig.dir.path().join(name), text).unwrap();
        }
    }
}

/// The feed of a relay over `files`, with a lane for each transport.
async fn fed(files: &[(&str, String)]) -> (Prepared, ChangeLane, ChangeLane) {
    let mut rig = Rig::prepare(files, "").await;
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: CallBound::default(),
            states: ConnStates::default(),
            stores: BTreeMap::default(),
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: Normalize::None,
        })
    });
    let feed = Arc::new(ChangeFeed::new());
    let lanes = (
        feed.subscribe(Transport::Sse),
        feed.subscribe(Transport::WebSocket),
    );
    rig.registry.tell_changes(feed);
    (rig, lanes.0, lanes.1)
}

fn set_file(key: &str, flags: &str) -> String {
    format!("apiKeys: [{}]\nflags:\n  - key: {flags}\n", word_of(key))
}

fn two_sets() -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set_file(KEY_WORDS, "a.yaml")),
        ("flagsets/b.yaml", set_file(OTHER_KEY_WORDS, "b.yaml")),
        ("a.yaml", format!("f:\n{FLAG}g:\n{FLAG}")),
        ("b.yaml", format!("f:\n{FLAG}")),
    ]
}

async fn drain(lane: &mut ChangeLane) -> Vec<Change> {
    let mut all = Vec::new();
    while lane.waiting() > 0 {
        all.push(lane.next().await.unwrap());
    }
    all
}

#[rstest]
#[tokio::test]
async fn the_changes_of_files_are_those_of_the_go_relay() {
    let steps: Vec<Step> =
        serde_json::from_str(include_str!("../fixtures/change_feed/steps.json")).unwrap();
    let rows: Vec<Row> =
        serde_json::from_str(include_str!("../fixtures/change_feed/rows.json")).unwrap();
    assert_eq!(steps.len(), rows.len());
    let files = [
        (
            "flagsets/a.yaml",
            format!(
                "{}segments:\n  - key: segs.yaml\n",
                set_file(KEY_WORDS, "flags.yaml")
            ),
        ),
        (
            "flagsets/one.yaml",
            "public: true\nflags:\n  - key: one.yaml\n".to_owned(),
        ),
        (
            "flagsets/two.yaml",
            "public: true\nflags:\n  - key: two.yaml\n".to_owned(),
        ),
    ];
    let (mut rig, _sse, mut lane) = fed(&files).await;
    for (step, row) in steps.iter().zip(rows) {
        assert_eq!(step.name, row.name);
        step.files.write(&rig);
        rig.loader.pass().await;
        let snapshot = rig.registry.load();
        let tag = |set| snapshot.identity(set).tag.to_string();
        let set = snapshot.resolve(&word_of(KEY_WORDS)).unwrap();
        assert_eq!(tag(&set), row.tag, "{}", row.name);
        assert_eq!(tag(&snapshot.public().unwrap()), row.public, "{}", row.name);
        let got: Vec<Told> = drain(&mut lane).await.iter().map(told).collect();
        // the row is the change before the setting of the relay is left out: no client is told of that one
        let want = if row.name == "span attributes alone" {
            Vec::new()
        } else {
            row.changes
        };
        assert_eq!(got, want, "{}", row.name);
    }
}

#[rstest]
#[tokio::test]
async fn a_changed_file_tells_its_flags_of_its_flag_set_and_a_quiet_pass_tells_nothing() {
    let (mut rig, mut sse, mut socket) = fed(&two_sets()).await;
    rig.loader.pass().await;
    let first = drain(&mut socket).await;
    assert_eq!(first.len(), 2, "both flag sets are new");
    drain(&mut sse).await;
    let compared = rig.registry.publications().differences;

    rig.loader.pass().await;
    assert_eq!((sse.waiting(), socket.waiting()), (0, 0), "a quiet pass");
    assert_eq!(rig.registry.publications().differences, compared);

    let changed = FLAG.replace("variation: a", "variation: b");
    std::fs::write(
        rig.dir.path().join("a.yaml"),
        format!("f:\n{FLAG}g:\n{changed}h:\n{FLAG}"),
    )
    .unwrap();
    rig.loader.pass().await;
    for lane in [&mut sse, &mut socket] {
        let change = lane.next().await.unwrap();
        assert_eq!(change.flag_set, "a");
        assert_eq!(names(&change), ["added:h", "updated:g"]);
        assert_eq!(change.identity.number, rig.registry.load().number());
        assert!(!change.removed);
        assert_eq!(lane.waiting(), 0, "the other flag set did not change");
    }
    assert_eq!(
        rig.registry.publications().differences,
        compared.saturating_add(1)
    );
}

#[rstest]
#[tokio::test]
async fn a_reader_that_does_not_read_holds_one_entry_with_the_newest_state() {
    let (mut rig, mut sse, mut socket) = fed(&two_sets()).await;
    rig.loader.pass().await;
    for value in 3..40 {
        let flags = format!("f:\n{}", FLAG.replace("a: 1", &format!("a: {value}")));
        std::fs::write(rig.dir.path().join("a.yaml"), flags).unwrap();
        rig.loader.pass().await;
        assert_eq!((sse.waiting(), socket.waiting()), (2, 2));
    }
    assert_eq!((sse.merged(), socket.merged()), (37, 37));
    let served = rig.registry.load();
    let set = served.resolve(&word_of(KEY_WORDS)).unwrap();
    for lane in [&mut sse, &mut socket] {
        let all = drain(lane).await;
        assert_eq!(all.len(), 2, "one for each flag set");
        assert_eq!(all[0].flag_set, "a");
        assert_eq!(all[0].identity, served.identity(&set));
        assert_eq!(names(&all[0]), ["added:f"], "g came and went unseen");
        assert!(Arc::ptr_eq(
            &all[0].difference.added["f"].flag,
            &set.flags["f"].prepared
        ));
    }
}

#[rstest]
#[tokio::test]
async fn a_flag_that_did_not_change_is_the_same_object_after_its_file_did() {
    let mut rig = Rig::prepare(&two_sets(), "").await;
    rig.loader.pass().await;
    let before = rig.registry.load().resolve(&word_of(KEY_WORDS)).unwrap();
    let changed = FLAG.replace("a: 1", "a: 7");
    std::fs::write(
        rig.dir.path().join("a.yaml"),
        format!("# moved\ng:\n{changed}f:\n{FLAG}"),
    )
    .unwrap();
    rig.loader.pass().await;
    let after = rig.registry.load().resolve(&word_of(KEY_WORDS)).unwrap();
    assert!(Arc::ptr_eq(
        &before.flags["f"].prepared,
        &after.flags["f"].prepared
    ));
    assert!(!Arc::ptr_eq(
        &before.flags["g"].prepared,
        &after.flags["g"].prepared
    ));
    assert_eq!(rig.registry.publications().differences, 0, "nobody listens");
}

#[rstest]
#[tokio::test]
async fn a_removed_flag_set_is_told_as_removed() {
    let (mut rig, _sse, mut lane) = fed(&two_sets()).await;
    rig.loader.pass().await;
    drain(&mut lane).await;
    std::fs::remove_file(rig.dir.path().join("flagsets/b.yaml")).unwrap();
    rig.loader.pass().await;
    let change = lane.next().await.unwrap();
    assert_eq!((change.flag_set.as_str(), change.removed), ("b", true));
    assert_eq!(names(&change), ["deleted:f"]);
    assert_eq!(change.identity.number, rig.registry.load().number());
}
