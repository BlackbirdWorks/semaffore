//! OFREP rows with segment rules: files for flags and segments, an in-memory store, one prefetch per request.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use semaffore_core::{SegmentSetup, Store, default_key};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::{Value, json};

use crate::Rig;

const SET: &str =
    "name: s\npublic: true\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mem, mode: lookup}\n  - {name: staff, members: [carol]}\n";
const FLAGS: &str = "
gated:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}
  defaultRule: {name: default, variation: b}
second:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: 'org in segment(\"beta\")', variation: a}
  defaultRule: {name: default, variation: b}
staff-only:
  variations: {a: A, b: B}
  targeting:
    - {name: staff, query: 'userId in segment(\"staff\")', variation: a}
  defaultRule: {name: default, variation: b}
";

async fn rig(store: &Arc<MemoryStore>) -> Rig {
    rig_with(store, FLAGS).await
}

async fn rig_with(store: &Arc<MemoryStore>, flags: &str) -> Rig {
    rig_of(store, flags, SEGMENTS).await
}

async fn rig_of(store: &Arc<MemoryStore>, flags: &str, segments: &str) -> Rig {
    let files = [
        ("flagsets/s.yaml", SET.to_owned()),
        ("flags.yaml", flags.to_owned()),
        ("segs.yaml", segments.to_owned()),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::default();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(store));
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    prepared.loader.pass().await;
    prepared.serve().await
}

async fn single(rig: &Rig, flag: &str, context: Value) -> Value {
    rig.client
        .post(rig.url(&format!("/ofrep/v1/evaluate/flags/{flag}")))
        .header("Content-Type", "application/json")
        .body(json!({ "context": context }).to_string())
        .send()
        .await
        .unwrap()
        .text()
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
        .unwrap()
}

#[tokio::test]
async fn single_rows_member_non_member_static_and_store_error() {
    struct Row {
        name: &'static str,
        flag: &'static str,
        user: &'static str,
        down: bool,
        want_variant: &'static str,
        want_status: Option<&'static str>,
        want_cacheable: bool,
    }
    let rows = [
        Row {
            name: "member",
            flag: "gated",
            user: "alice",
            down: false,
            want_variant: "a",
            want_status: None,
            want_cacheable: false,
        },
        Row {
            name: "non member",
            flag: "gated",
            user: "bob",
            down: false,
            want_variant: "b",
            want_status: None,
            want_cacheable: false,
        },
        Row {
            name: "static member",
            flag: "staff-only",
            user: "carol",
            down: false,
            want_variant: "a",
            want_status: None,
            want_cacheable: false,
        },
        Row {
            name: "static non member",
            flag: "staff-only",
            user: "dave",
            down: false,
            want_variant: "b",
            want_status: None,
            want_cacheable: false,
        },
        Row {
            name: "store down is not a member",
            flag: "gated",
            user: "alice",
            down: true,
            want_variant: "b",
            want_status: Some("STORE_ERROR"),
            want_cacheable: false,
        },
    ];
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_set(
            &default_key("", "beta", semaffore_config::Layout::Set),
            &["alice"],
        );
        store.set_down(row.down);
        let rig = Box::pin(rig(&store)).await;
        let got = single(
            &rig,
            row.flag,
            json!({"targetingKey": "t", "userId": row.user}),
        )
        .await;
        assert_eq!(got["variant"], row.want_variant, "{}", row.name);
        assert_eq!(
            got["metadata"]
                .get("semaphore_segmentStatus")
                .and_then(Value::as_str),
            row.want_status,
            "{}",
            row.name
        );
        assert_eq!(
            got["metadata"].get("semaphore_cacheable").is_some(),
            row.want_cacheable,
            "{}",
            row.name
        );
        rig.stop().await;
    }
}

#[tokio::test]
async fn bulk_prefetches_once_for_every_flag() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(
        &default_key("", "beta", semaffore_config::Layout::Set),
        &["alice", "acme"],
    );
    let rig = Box::pin(rig(&store)).await;
    let got: Value = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("Content-Type", "application/json")
        .body(
            json!({"context": {"targetingKey": "t", "userId": "alice", "org": "acme"}}).to_string(),
        )
        .send()
        .await
        .unwrap()
        .text()
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
        .unwrap();
    let variants: HashMap<&str, &str> = got["flags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| (f["key"].as_str().unwrap(), f["variant"].as_str().unwrap()))
        .collect();
    assert_eq!(variants["gated"], "a");
    assert_eq!(variants["second"], "a");
    assert_eq!(variants["staff-only"], "b");
    // two flags, two attributes of the same segment: one call to the store
    assert_eq!(store.calls(), 1);
    rig.stop().await;
}

#[tokio::test]
async fn undefined_segments_are_reported_once_and_the_rule_matches_nobody() {
    let files = [
        ("flagsets/s.yaml", SET.to_owned()),
        (
            "flags.yaml",
            FLAGS.replace("segment(\"staff\")", "segment(\"ghost\")"),
        ),
        ("segs.yaml", SEGMENTS.to_owned()),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores: BTreeMap::from([("mem".to_owned(), store)]),
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    let sink = crate::capture();
    prepared.loader.pass().await;
    prepared.loader.pass().await;
    let text = sink.text();
    let told: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("segment that is not defined"))
        .collect();
    assert_eq!(told.len(), 1, "{text}");
    assert!(
        told[0].contains("flag_set=s flag=staff-only segment=ghost"),
        "{}",
        told[0]
    );
    let rig = prepared.serve().await;
    let got = single(
        &rig,
        "staff-only",
        json!({"targetingKey": "k", "userId": "carol"}),
    )
    .await;
    assert_eq!(got["variant"], "b");
}

/// A dynamic definition of a connection that is not there is told without the name of the segment.
#[tokio::test]
async fn a_rejected_dynamic_definition_is_told_without_its_name() {
    let files = [
        ("flagsets/s.yaml", SET.to_owned()),
        ("flags.yaml", FLAGS.to_owned()),
        (
            "segs.yaml",
            SEGMENTS.replace("connection: mem", "connection: nowhere"),
        ),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores: BTreeMap::default(),
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    let sink = crate::capture();
    prepared.loader.pass().await;
    let text = sink.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("dynamic segment definitions rejected"))
        .collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(!lines[0].contains("beta"), "{}", lines[0]);
}

const HOLD_FLAGS: &str = "
short-and:
  variations: {old: false, new: true}
  targeting:
    - {query: 'plan eq \"pro\" and targetingKey in segment(\"beta\")', variation: new}
  defaultRule: {variation: old}
  metadata: {owner: growth, semaphore_cacheable: true, gofeatureflag_cacheable: true}
matched-or:
  variations: {old: false, new: true}
  targeting:
    - {query: 'plan eq \"free\" or targetingKey in segment(\"beta\")', variation: new}
  defaultRule: {variation: old}
earlier-rule:
  variations: {old: false, new: true}
  targeting:
    - {query: 'plan eq \"free\"', variation: new}
    - {query: 'targetingKey in segment(\"beta\")', variation: old}
  defaultRule: {variation: old}
switched-off:
  variations: {old: false, new: true}
  disable: true
  targeting:
    - {query: 'targetingKey in segment(\"beta\")', variation: new}
  defaultRule: {variation: old}
static-not-reached:
  variations: {old: false, new: true}
  targeting:
    - {query: 'plan eq \"pro\" and targetingKey in segment(\"staff\")', variation: new}
  defaultRule: {variation: old}
  metadata: {semaphore_cacheable: mine}
";

/// A flag that uses a segment whose members live in a store is never told to be cacheable, whether or not the
/// evaluation reaches the segment, and the two keys that the flag wrote itself are dropped. A static segment follows
/// the evaluation.
#[tokio::test]
async fn a_flag_with_a_dynamic_segment_is_never_cacheable() {
    let store = Arc::new(MemoryStore::new());
    let rig = Box::pin(rig_with(&store, HOLD_FLAGS)).await;
    let context = json!({"targetingKey": "u1", "plan": "free"});
    let cases = [
        (
            "short-and",
            json!({"owner": "growth", "semaphore_defaultRule": true}),
        ),
        ("matched-or", Value::Null),
        ("earlier-rule", Value::Null),
        ("switched-off", Value::Null),
        (
            "static-not-reached",
            json!({
                "gofeatureflag_cacheable": true,
                "semaphore_cacheable": true,
                "semaphore_defaultRule": true,
            }),
        ),
    ];
    let bulk: Value = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("Content-Type", "application/json")
        .body(json!({ "context": context }).to_string())
        .send()
        .await
        .unwrap()
        .text()
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
        .unwrap();
    for (flag, want) in cases {
        let got = single(&rig, flag, context.clone()).await;
        assert_eq!(got["metadata"], want, "{flag}: {got}");
        let item = bulk["flags"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["key"] == flag)
            .unwrap();
        assert_eq!(
            item["metadata"].get("gofeatureflag_cacheable"),
            None,
            "{flag}"
        );
        if flag == "short-and" {
            assert_eq!(item["metadata"], want, "{flag}: {item}");
        }
    }
}

/// `company.id` behind a plain `company` is a missing subject for a static, a lookup and a snapshot segment: the rest
/// of the rule decides (semaphore `rules/parser/compiled.go`).
#[tokio::test]
async fn a_segment_term_behind_a_value_that_is_not_an_object_is_not_a_member() {
    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: staff, members: [carol]}\n  - {name: beta, connection: mem, mode: lookup}\n  - {name: snap, connection: mem}\n";
    let flags = ["staff", "beta", "snap"]
        .into_iter()
        .map(|name| {
            format!(
                "{name}-or:
  variations: {{a: A, b: B}}
  targeting:
    - {{query: 'company.id in segment(\"{name}\") or plan eq \"pro\"', variation: a}}
  defaultRule: {{variation: b}}
{name}-not:
  variations: {{a: A, b: B}}
  targeting:
    - {{query: '{{\"!\":[{{\"inSegment\":[{{\"var\":\"company.id\"}},\"{name}\"]}}]}}', variation: a}}
  defaultRule: {{variation: b}}
"
            )
        })
        .collect::<Vec<_>>()
        .concat();
    let store = Arc::new(MemoryStore::new());
    store.put_set(
        &default_key("", "snap", semaffore_config::Layout::Set),
        &["acme"],
    );
    let rig = Box::pin(rig_of(&store, &flags, segments)).await;
    for name in ["staff", "beta", "snap"] {
        for flag in [format!("{name}-or"), format!("{name}-not")] {
            let got = single(
                &rig,
                &flag,
                json!({"targetingKey": "u", "plan": "pro", "company": "acme"}),
            )
            .await;
            assert_eq!(got["variant"], "a", "{flag}: {got}");
        }
    }
}
